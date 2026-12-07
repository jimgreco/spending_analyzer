"""Integration checks against an explicitly supplied, disposable PostgreSQL DB.
Set SPENDING_TEST_DATABASE_URL to a local database whose name ends in _test.
Never point this suite at a database containing real data: it clears test tables.
"""
import os
import hashlib
import json
import threading
import unittest
from unittest.mock import patch

import psycopg2.extensions
from fastapi.testclient import TestClient
import test_tag_model as model_tests
from test_tag_model import app, transaction, decision

TEST_DSN=os.getenv('SPENDING_TEST_DATABASE_URL','')


@unittest.skipUnless(TEST_DSN, 'Set SPENDING_TEST_DATABASE_URL to a disposable local test DB')
class CategorizationApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        config=psycopg2.extensions.parse_dsn(TEST_DSN)
        host=config.get('host','')
        if not config.get('dbname','').endswith('_test') or not (host in ('localhost','127.0.0.1') or host.startswith('/tmp/')):
            raise RuntimeError('Integration tests require an explicitly named local _test database')
        cls.patches=[patch.object(app,'DATABASE_URL',TEST_DSN),patch.object(app,'_pool',None),patch.object(app,'LOCAL_DEV',False)]
        for p in cls.patches:p.start()
        app.init_db()
        app.init_db()  # new columns/table/index must be idempotent
        cls.client=TestClient(app.app)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        app.app.dependency_overrides.clear()
        if app._pool:app._pool.closeall()
        for p in reversed(cls.patches):p.stop()

    def setUp(self):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('TRUNCATE users, upload_jobs RESTART IDENTITY CASCADE')
                cur.execute("INSERT INTO users(email,name) VALUES('owner@example.test','Test owner'),('other@example.test','Other owner') RETURNING id")
                self.uid,self.other=[r[0] for r in cur.fetchall()]
                cur.execute("INSERT INTO tags(user_id,name) VALUES(%s,'Groceries'),(%s,'Home') RETURNING id",(self.uid,self.uid))
                self.grocery,self.home=[r[0] for r in cur.fetchall()]
        self.user={'id':self.uid,'role':'owner','is_owner':True,'name':'Test owner','email':'owner@example.test'}
        app.app.dependency_overrides[app.get_current_user]=lambda:self.user

    def insert(self, owner=None, manual=False, scope=None, review=False, tag=None, status='active', key='synthetic'):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO transactions(user_id,date,description,amount,source,dedup_key,
                    primary_tag_id,manually_corrected,correction_scope,needs_review,status,primary_migration_status)
                    VALUES(%s,'2026-07-25','EXAMPLE GROCERY',30,'Example card',%s,%s,%s,%s,%s,%s,'auto') RETURNING id""",
                    (owner or self.uid,key,tag,manual,scope,review,status))
                return cur.fetchone()[0]

    def test_issuer_filter_lists_bank_synced_and_uploaded_sources(self):
        synced=self.insert(key='synced')
        foreign=self.insert(owner=self.other,key='foreign')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE transactions SET source='Chase Checking' WHERE id=%s",(synced,))
                cur.execute("UPDATE transactions SET source='Other Bank' WHERE id=%s",(foreign,))
                cur.execute("INSERT INTO uploaded_files(user_id,filename,file_hash,source) VALUES(%s,'a.pdf','h1','Amex')",(self.uid,))
        sources=self.client.get('/api/uploads').json()['all_sources']
        self.assertEqual(sources,['Amex','Chase Checking'])

    def sources_of(self, *ids):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT id, source FROM transactions WHERE id=ANY(%s)',(list(ids),))
                return dict(cur.fetchall())

    def test_rename_issuer_moves_rows_uploads_and_bank_accounts(self):
        wrong=self.insert(key='wrong')
        deleted=self.insert(key='deleted',status='deleted')
        foreign=self.insert(owner=self.other,key='foreign')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO uploaded_files(user_id,filename,file_hash,source) VALUES(%s,'a.pdf','h1','Example card')",(self.uid,))
                cur.execute("INSERT INTO plaid_items(user_id,item_id,access_token,institution_name) VALUES(%s,'item-x','tok','Bank') RETURNING id",(self.uid,))
                cur.execute("""INSERT INTO plaid_accounts(item_id,account_id,name,source,sync_from)
                    VALUES(%s,'acct-x','Checking','Example card','2026-01-01')""",(cur.fetchone()[0],))
        r=self.client.post('/api/sources/rename',json={'from_source':'Example card','to_source':' Chase '})
        self.assertEqual(r.status_code,200,r.text)
        self.assertEqual((r.json()['transactions'],r.json()['uploads'],r.json()['bank_accounts']),(2,1,1))
        self.assertEqual(self.sources_of(wrong,deleted,foreign),{wrong:'Chase',deleted:'Chase',foreign:'Example card'})
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT source FROM plaid_accounts WHERE account_id='acct-x'")
                self.assertEqual(cur.fetchone()[0],'Chase')
        self.assertEqual(self.client.post('/api/sources/rename',json={'from_source':'Nope','to_source':'X'}).status_code,404)
        self.user['role']='read'
        self.assertEqual(self.client.post('/api/sources/rename',json={'from_source':'Chase','to_source':'X'}).status_code,403)

    def test_set_issuer_on_selected_transactions_only(self):
        a,b=self.insert(key='a'),self.insert(key='b')
        foreign=self.insert(owner=self.other,key='foreign')
        r=self.client.post('/api/transactions/bulk-source',json={'ids':[a,foreign],'source':'Amex'})
        self.assertEqual(r.json()['updated'],1)
        self.assertEqual(self.sources_of(a,b,foreign),{a:'Amex',b:'Example card',foreign:'Example card'})
        self.assertEqual(self.client.post('/api/transactions/bulk-source',json={'ids':[a],'source':'  '}).status_code,400)

    def test_dedupe_issuer_pairs_synced_with_statement_rows(self):
        def row(key, date, amount, source='Chase', status='active'):
            with app.db() as conn:
                with conn.cursor() as cur:
                    cur.execute("""INSERT INTO transactions(user_id,date,description,amount,source,dedup_key,status,primary_migration_status)
                        VALUES(%s,%s,'COFFEE',%s,%s,%s,%s,'auto') RETURNING id""",(self.uid,date,amount,source,key,status))
                    return cur.fetchone()[0]
        stmt=row('stmt-1','2026-11-01',20)
        synced=row('plaid:1','2026-11-01',20)
        stmt2a,stmt2b=row('stmt-2a','2026-11-02',5),row('stmt-2b','2026-11-02',5)
        twin_a,twin_b,twin_c=row('plaid:2a','2026-11-02',5),row('plaid:2b','2026-11-02',5),row('plaid:2c','2026-11-02',5)
        other_day=row('plaid:3','2026-11-03',20)
        other_issuer=row('plaid:4','2026-11-01',20,source='Amex')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE transactions SET primary_tag_id=%s, manually_corrected=TRUE WHERE id=%s",(self.home,synced))
        preview=self.client.post('/api/sources/dedupe',json={'source':'Chase'}).json()
        self.assertEqual((preview['pairs'],preview['deduped']),(3,0))
        self.assertEqual(self.client.post('/api/sources/dedupe',json={'source':'Chase','apply':True}).json()['deduped'],3)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id, status, dedup_of FROM transactions WHERE id=ANY(%s)",
                            ([stmt,synced,stmt2a,stmt2b,twin_a,twin_b,twin_c,other_day,other_issuer],))
                got={r[0]:(r[1],r[2]) for r in cur.fetchall()}
                cur.execute("SELECT primary_tag_id FROM transactions WHERE id=%s",(stmt,))
                self.assertEqual(cur.fetchone()[0],self.home)
        self.assertEqual(got[synced],('deduped','stmt-1'))
        self.assertEqual((got[twin_a],got[twin_b]),(('deduped','stmt-2a'),('deduped','stmt-2b')))
        for kept in (stmt,stmt2a,stmt2b,twin_c,other_day,other_issuer):
            self.assertEqual(got[kept],('active',None))
        self.assertEqual(self.client.post('/api/sources/dedupe',json={'source':'Chase'}).json()['pairs'],0)
        self.user['role']='read'
        self.assertEqual(self.client.post('/api/sources/dedupe',json={'source':'Chase'}).status_code,403)

    def test_guide_persistence_owner_scope_and_read_only_permissions(self):
        self.assertEqual(self.client.get('/api/categorization-guide').json(),{'guide':''})
        self.assertEqual(self.client.put('/api/categorization-guide',json={'guide':' Food for home. '}).status_code,200)
        self.assertEqual(self.client.get('/api/categorization-guide').json()['guide'],'Food for home.')
        self.user['id']=self.other
        self.assertEqual(self.client.get('/api/categorization-guide').json()['guide'],'')
        self.user.update(id=self.uid,role='read')
        self.assertEqual(self.client.put('/api/categorization-guide',json={'guide':'changed'}).status_code,403)
        self.assertEqual(self.client.put('/api/transactions/1/primary-tag',json={'primary_tag':'Home'}).status_code,403)
        self.user['role']='owner'
        self.assertEqual(self.client.put('/api/categorization-guide',json={'guide':'x'*12001}).status_code,422)

    def history_ids(self):
        return {r['id'] for r in app.load_categorization_context(self.uid)[1]}

    def tag_names(self, tx):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('''SELECT tg.name FROM transaction_tags tt JOIN tags tg ON tg.id=tt.tag_id
                               WHERE tt.transaction_id=%s ORDER BY tg.name''',(tx,))
                return [r[0] for r in cur.fetchall()]

    def test_primary_tag_edit_resolves_review_and_becomes_history(self):
        tx=self.insert(review=True,tag=self.grocery)
        self.assertEqual(self.history_ids(),set())
        response=self.client.put(f'/api/transactions/{tx}/primary-tag',json={'primary_tag':'Home'})
        self.assertEqual(response.status_code,200,response.text)
        row=self.client.get('/api/transactions').json()['transactions'][0]
        self.assertEqual(row['primary_tag'],'Home')
        self.assertIn('Groceries',row['tags'])
        self.assertFalse(row['needs_review'])
        self.assertEqual(self.client.get('/api/transactions?status=review').json()['total'],0)
        history=app.load_categorization_context(self.uid)[1]
        self.assertEqual([(r['id'],r['primary_tag'],r['tags']) for r in history],[(tx,'Home',['Groceries'])])
        self.client.put(f'/api/transactions/{tx}/primary-tag',json={'primary_tag':None})
        self.assertIsNone(app.load_categorization_context(self.uid)[1][0]['primary_tag'])
        self.assertEqual(self.client.put(f'/api/transactions/{tx}/primary-tag',json={'primary_tag':'  '}).status_code,400)

    def test_history_is_every_human_decision_and_nothing_else(self):
        legacy=self.insert(manual=True,tag=self.grocery)
        preference=self.insert(manual=True,scope='similar',tag=self.home)
        one_time=self.insert(manual=True,scope='transaction',tag=self.home)
        self.insert(manual=False,tag=self.home)
        self.insert(manual=True,review=True,tag=self.home)
        self.insert(manual=True,status='deleted',tag=self.home)
        self.insert(owner=self.other,manual=True)
        self.assertEqual(self.history_ids(),{legacy,preference,one_time})

    def test_secondary_tag_edits_become_history_without_resolving_review(self):
        tx=self.insert(tag=self.grocery)
        self.assertEqual(self.client.put(f'/api/transactions/{tx}/tags',json={'tags':['Shared',' ','Shared']}).status_code,200)
        self.assertEqual(self.tag_names(tx),['Shared'])
        self.assertEqual(app.load_categorization_context(self.uid)[1][0]['tags'],['Shared'])
        queued=self.insert(review=True,key='queued')
        self.client.post('/api/transactions/bulk-tag',json={'ids':[queued],'tag':'Shared','action':'add'})
        self.assertEqual(self.client.get('/api/transactions?status=review').json()['total'],1)
        self.assertNotIn(queued,self.history_ids())

    def test_bulk_set_primary_and_ownership(self):
        own=self.insert(review=True)
        foreign=self.insert(owner=self.other,manual=True)
        response=self.client.post('/api/transactions/bulk-tag',json={'ids':[own,foreign],'tag':'Home',
            'action':'set-primary'})
        self.assertEqual(response.json()['updated'],1)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT primary_tag_id FROM transactions WHERE id=%s',(foreign,))
                self.assertIsNone(cur.fetchone()[0])
        self.assertEqual(self.client.put(f'/api/transactions/{foreign}/primary-tag',json={'primary_tag':'Home'}).status_code,404)
        self.assertEqual(self.client.get('/api/transactions?status=review').json()['total'],0)
        self.assertEqual(self.history_ids(),{own})

    def test_clear_all_resolves_review_as_untagged_history(self):
        tx=self.insert(review=True,tag=self.home)
        self.client.put(f'/api/transactions/{tx}/tags',json={'tags':['Shared']})
        self.assertEqual(self.client.delete(f'/api/transactions/{tx}/tags').status_code,200)
        self.assertEqual(self.tag_names(tx),[])
        history=app.load_categorization_context(self.uid)[1]
        self.assertEqual([(r['id'],r['primary_tag'],r['tags']) for r in history],[(tx,None,[])])
        self.assertEqual(self.client.get('/api/transactions?status=review').json()['total'],0)

    def test_review_accept_reject_and_modify(self):
        accept=self.insert(review=True,tag=self.grocery,key='accept')
        reject=self.insert(review=True,tag=self.grocery,key='reject')
        modify=self.insert(review=True,tag=self.grocery,key='modify')
        for tx in (accept,reject,modify):
            self.client.put(f'/api/transactions/{tx}/tags',json={'tags':['Shared']})
        self.assertEqual(self.history_ids(),set())
        ok=self.client.post(f'/api/transactions/{accept}/review',json={'primary_tag':'Groceries','tags':['Shared']})
        self.assertEqual(ok.status_code,200,ok.text)
        self.client.post(f'/api/transactions/{reject}/review',json={'primary_tag':None,'tags':[]})
        self.client.post(f'/api/transactions/{modify}/review',json={'primary_tag':'Home','tags':['Home','Trip',' ']})
        self.assertEqual(self.client.get('/api/transactions?status=review').json()['total'],0)
        history={r['id']:(r['primary_tag'],r['tags']) for r in app.load_categorization_context(self.uid)[1]}
        self.assertEqual(history,{accept:('Groceries',['Shared']),reject:(None,[]),modify:('Home',['Trip'])})

    def test_accept_all_applies_proposals_and_legacy_suggestions(self):
        proposed=self.insert(review=True,tag=self.grocery,key='proposed')
        legacy=self.insert(review=True,key='legacy')
        done=self.insert(tag=self.home,key='done')
        foreign=self.insert(owner=self.other,review=True,key='foreign')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('UPDATE transactions SET suggested_tag_id=%s WHERE id=%s',(self.home,legacy))
        response=self.client.post('/api/review/accept',json={'ids':[proposed,legacy,done,foreign]})
        self.assertEqual(response.json()['accepted'],2)
        history={r['id']:r['primary_tag'] for r in app.load_categorization_context(self.uid)[1]}
        self.assertEqual(history,{proposed:'Groceries',legacy:'Home'})
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT needs_review FROM transactions WHERE id=%s',(foreign,))
                self.assertTrue(cur.fetchone()[0])

    def test_review_permissions_and_ownership(self):
        own=self.insert(review=True)
        foreign=self.insert(owner=self.other,review=True)
        self.assertEqual(self.client.post(f'/api/transactions/{foreign}/review',json={'primary_tag':'Home'}).status_code,404)
        self.user['role']='read'
        self.assertEqual(self.client.post(f'/api/transactions/{own}/review',json={'primary_tag':'Home'}).status_code,403)
        self.assertEqual(self.client.post('/api/review/accept',json={'ids':[own]}).status_code,403)
        self.user['role']='owner'
        self.assertEqual(self.client.post('/api/review/accept',json={'ids':[]}).status_code,422)
        self.assertEqual(self.client.get('/api/categorization-corrections').status_code,404)

    def recategorize(self, results, after_id=0):
        client=model_tests.TagModelTests().make_client(results)
        with model_tests.patch_claude(client):
            return self.client.post('/api/review/recategorize',json={'after_id':after_id})

    def test_recategorize_reruns_untouched_pending_items(self):
        past=self.insert(manual=True,tag=self.home,key='past')
        repeat=self.insert(review=True,key='repeat')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('UPDATE transactions SET suggested_tag_id=%s WHERE id=%s',(self.grocery,repeat))
        uncertain=self.insert(review=True,key='uncertain')
        flagged=self.insert(review=True,key='flagged')
        tagged=self.insert(review=True,key='tagged')
        failed=self.insert(review=True,key='failed')
        touched=self.insert(review=True,key='touched')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE transactions SET categorization_reason='Possible duplicate of a bank-synced row; verify.' WHERE id=%s",(flagged,))
                cur.execute("UPDATE transactions SET categorization_reason='Old reason.', suggested_tag_id=%s WHERE id=%s",(self.grocery,failed))
                cur.execute("UPDATE transactions SET manually_corrected=TRUE WHERE id=%s",(touched,))
                cur.execute("INSERT INTO tags(user_id,name) VALUES(%s,'Shared') RETURNING id",(self.uid,))
                cur.execute("INSERT INTO transaction_tags VALUES(%s,%s)",(tagged,cur.fetchone()[0]))
        # Rows are sent in id order: repeat, uncertain, flagged, tagged, failed.
        response=self.recategorize([decision(0,'Home',ids=[past]),decision(1,'Home','medium'),
                                    decision(2,'Home',ids=[past]),decision(3,'Home',ids=[past])])
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(response.json(),{'processed':5,'updated':4,'filed':1,'last_id':failed,'done':True})
        rows={r['id']:r for r in self.client.get('/api/transactions?status=active').json()['transactions']}
        self.assertEqual((rows[repeat]['primary_tag'],rows[repeat]['needs_review'],rows[repeat]['suggested_tag']),('Home',False,None))
        self.assertEqual((rows[uncertain]['primary_tag'],rows[uncertain]['needs_review']),('Home',True))
        self.assertTrue(rows[flagged]['needs_review'])
        self.assertIn('Possible duplicate',rows[flagged]['categorization_reason'])
        self.assertTrue(rows[tagged]['needs_review'])
        self.assertEqual(rows[tagged]['tags'],['Shared'])
        self.assertIn('already had other tags',rows[tagged]['categorization_reason'])
        self.assertEqual((rows[failed]['primary_tag'],rows[failed]['suggested_tag'],rows[failed]['categorization_reason']),
                         (None,'Groceries','Old reason.'))
        self.assertIsNone(rows[touched]['primary_tag'])
        # Re-categorized proposals are never history until a person decides.
        self.assertEqual(self.history_ids(),{past})

    def test_recategorize_pages_permissions_and_ai_unavailable(self):
        ids=[self.insert(review=True,key=f'page-{i}') for i in range(3)]
        foreign=self.insert(owner=self.other,review=True,key='foreign')
        with patch.object(app,'RECATEGORIZE_BATCH',2):
            first=self.recategorize([decision(0,'Home','low'),decision(1,'Home','low')]).json()
            self.assertEqual((first['processed'],first['last_id'],first['done']),(2,ids[1],False))
            second=self.recategorize([decision(0,'Home','low')],after_id=first['last_id']).json()
            self.assertEqual((second['processed'],second['done']),(1,True))
        self.assertEqual(self.recategorize([],after_id=ids[-1]).json()['done'],True)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT primary_tag_id FROM transactions WHERE id=%s',(foreign,))
                self.assertIsNone(cur.fetchone()[0])
        with patch.dict('os.environ',{'ANTHROPIC_API_KEY':''}):
            self.assertEqual(self.client.post('/api/review/recategorize',json={}).status_code,503)
        self.user['role']='read'
        self.assertEqual(self.client.post('/api/review/recategorize',json={}).status_code,403)

    def test_import_preserves_row_identity_review_and_dedup(self):
        # Row 0 repeats a past decision exactly, so it is filed without review.
        existing=self.insert(key='existing',tag=self.home,manual=True,scope='transaction')
        rows=[dict(transaction(amount=30),dedup_key='new-30'),dict(transaction(amount=300),dedup_key='new-300'),
              dict(transaction(amount=20),dedup_key='existing')]
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO upload_jobs(id,user_id,filename) VALUES('test-job',%s,'synthetic.csv')",(self.uid,))
        helper=model_tests.TagModelTests()
        client=helper.make_client([decision(0,'Home',ids=[existing]),decision(1,'Home','medium'),decision(2)])
        with patch.object(app,'parse_file_bytes',return_value=(rows,'Example card',None)),model_tests.patch_claude(client):
            app._process_upload_job('test-job',self.uid,'synthetic.csv',b'fake statement',False)
        job=self.client.get('/api/upload/status/test-job').json()
        self.assertEqual(job['status'],'done',job)
        self.assertEqual((job['result']['new'],job['result']['dupes'],job['result']['needs_review']),(2,1,1))
        self.assertEqual(job['result']['file_hash'], hashlib.md5(b'fake statement').hexdigest())
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT id FROM uploaded_files WHERE user_id=%s AND file_hash=%s',
                            (self.uid, job['result']['file_hash']))
                self.assertEqual(job['result']['new_upload_id'], cur.fetchone()[0])
        review_rows=self.client.get('/api/transactions?status=review').json()['transactions']
        self.assertEqual(len(review_rows),1)
        self.assertEqual(review_rows[0]['amount'],300)
        # Uncertain proposals are applied and queued, never held back unassigned.
        self.assertEqual(review_rows[0]['primary_tag'],'Home')
        self.assertIsNone(review_rows[0]['suggested_tag'])
        self.assertEqual(self.client.get('/api/transactions?status=deduped').json()['total'],1)
        stats=self.client.get('/api/stats')
        self.assertEqual(stats.status_code,200,stats.text)
        wrong=self.client.post('/api/upload?force=true&expected_file_hash='+('0'*32),
            files={'files':('synthetic.csv',b'not the same file','text/csv')})
        self.assertEqual(wrong.status_code,400)
        self.assertEqual(len(self.client.get('/api/upload/jobs').json()['jobs']),1)
        # Duplicate upload short-circuits before parsing or an AI call.
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO upload_jobs(id,user_id,filename) VALUES('test-job-repeat',%s,'synthetic.csv')",(self.uid,))
        with patch.object(app,'parse_file_bytes',side_effect=AssertionError('must not parse duplicate')):
            app._process_upload_job('test-job-repeat',self.uid,'synthetic.csv',b'fake statement',False)
        repeated_upload=self.client.get('/api/upload/status/test-job-repeat').json()['result']
        self.assertEqual(repeated_upload['status'],'already_imported')
        self.assertNotIn('new_upload_id', repeated_upload)

        # A forced reimport repairs one missing refund without touching category
        # corrections or manufacturing duplicate copies of existing rows.
        original=self.client.get('/api/transactions?search=EXAMPLE%20GROCERY').json()['transactions']
        original_id=next(r['id'] for r in original if r['amount']==30)
        self.client.put(f'/api/transactions/{original_id}/primary-tag',json={
            'primary_tag':'Home','correction_scope':'transaction'})
        refund=dict(transaction(description='REFUND',amount=-104.04),dedup_key='refund')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO upload_jobs(id,user_id,filename) VALUES('test-job-force',%s,'synthetic.csv')",(self.uid,))
        with patch.object(app,'parse_file_bytes',return_value=(rows+[refund],'Example card',None)), \
             patch.object(app,'assign_tags_with_ai',return_value=[app.review('Choose a category.')]*4):
            app._process_upload_job('test-job-force',self.uid,'synthetic.csv',b'fake statement',True)
        forced=self.client.get('/api/upload/status/test-job-force').json()
        self.assertEqual(forced['status'],'done',forced)
        self.assertEqual((forced['result']['new'],forced['result']['skipped']),(1,3))
        self.assertIsNone(forced['result']['new_upload_id'])
        self.assertEqual(forced['result']['file_hash'], job['result']['file_hash'])
        after=self.client.get('/api/transactions?search=EXAMPLE%20GROCERY').json()['transactions']
        self.assertEqual(next(r for r in after if r['id']==original_id)['primary_tag'],'Home')
        self.assertEqual(self.client.get('/api/transactions?status=deduped').json()['total'],1)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO upload_jobs(id,user_id,filename) VALUES('test-job-force-again',%s,'synthetic.csv')",(self.uid,))
        with patch.object(app,'parse_file_bytes',return_value=(rows+[refund],'Example card',None)), \
             patch.object(app,'assign_tags_with_ai',return_value=[app.review('Choose a category.')]*4):
            app._process_upload_job('test-job-force-again',self.uid,'synthetic.csv',b'fake statement',True)
        repeated=self.client.get('/api/upload/status/test-job-force-again').json()['result']
        self.assertEqual((repeated['new'],repeated['dupes'],repeated['skipped']),(0,0,4))
        self.assertIsNone(repeated['new_upload_id'])
        self.assertEqual(self.client.get('/api/transactions?status=deduped').json()['total'],1)

    def test_jobs_are_user_scoped_and_stale_work_is_recoverable(self):
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO upload_jobs(id,user_id,filename,status,updated_at)
                    VALUES('stale-job',%s,'synthetic.csv','categorizing',NOW()-INTERVAL '5 minutes')""",(self.uid,))
        jobs=self.client.get('/api/upload/jobs').json()['jobs']
        self.assertEqual(jobs[0]['status'],'interrupted')
        self.assertIn('Re-upload',jobs[0]['result']['message'])
        self.assertEqual(self.client.get('/api/upload/jobs?filename=synthetic.csv').json()['jobs'][0]['job_id'],'stale-job')
        self.assertEqual(self.client.get('/api/upload/jobs?filename=other.csv').json()['jobs'],[])
        self.user['id']=self.other
        self.assertEqual(self.client.get('/api/upload/status/stale-job').status_code,404)
        self.assertEqual(self.client.get('/api/upload/jobs').json()['jobs'],[])

    def test_new_import_display_name_changes_only_exact_owner_file_reference(self):
        own_tx=self.insert(manual=True,scope='transaction',tag=self.home,key='display-own')
        other_tx=self.insert(owner=self.other,manual=True,scope='transaction',tag=self.home,key='display-other')
        file_hash='a'*32
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE transactions SET import_file='original.csv' WHERE id=ANY(%s)",
                            ([own_tx,other_tx],))
                cur.execute("""INSERT INTO uploaded_files(user_id,filename,file_hash,source,tx_new)
                    VALUES(%s,'original.csv',%s,'Example card',1) RETURNING id""",
                    (self.uid,file_hash))
                upload_id=cur.fetchone()[0]
                cur.execute("""INSERT INTO uploaded_files(user_id,filename,file_hash,source)
                    VALUES(%s,'reserved.csv',%s,'Example card')""",
                    (self.uid,'b'*32))
                result={'status':'ok','filename':'original.csv','file_hash':file_hash,
                        'new_upload_id':upload_id}
                cur.execute("""INSERT INTO upload_jobs(id,user_id,filename,file_hash,status,result_json)
                    VALUES('new-display',%s,'original.csv',%s,'done',%s)""",
                    (self.uid,file_hash,json.dumps(result)))
                cur.execute("""INSERT INTO upload_jobs(id,user_id,filename,file_hash,status,result_json)
                    VALUES('forced-display',%s,'original.csv',%s,'done',%s)""",
                    (self.uid,file_hash,json.dumps({**result,'new_upload_id':None})))
        def rename(job_id,name):
            return self.client.patch('/api/uploads/display-name',
                json={'job_id':job_id,'new_name':name})
        self.assertEqual(rename('new-display','reserved.csv').status_code,409)
        self.assertEqual(rename('forced-display','Statement 2026-09.csv').status_code,409)
        self.user['role']='read'
        self.assertEqual(rename('new-display','Statement 2026-09.csv').status_code,403)
        self.user['role']='edit'
        self.user['id']=self.other
        self.assertEqual(rename('new-display','Statement 2026-09.csv').status_code,404)
        self.user['id']=self.uid
        response=rename('new-display','Statement 2026-09.csv')
        self.assertEqual(response.status_code,200,response.text)
        self.assertEqual(response.json()['updated'],1)
        self.assertEqual(rename('new-display','Statement 2026-09.csv').json()['updated'],0)
        self.assertEqual(rename('new-display','Different.csv').status_code,409)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT filename,source,file_hash FROM uploaded_files WHERE id=%s",(upload_id,))
                self.assertEqual(cur.fetchone(),('Statement 2026-09.csv','Example card',file_hash))
                cur.execute("""SELECT import_file,manually_corrected,primary_tag_id,transaction_type
                    FROM transactions WHERE id=%s""",(own_tx,))
                self.assertEqual(cur.fetchone(),('Statement 2026-09.csv',True,self.home,None))
                cur.execute("SELECT import_file FROM transactions WHERE id=%s",(other_tx,))
                self.assertEqual(cur.fetchone()[0],'original.csv')

    def test_concurrent_uploads_of_same_file_insert_once(self):
        rows=[dict(transaction(),dedup_key='single')]
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO upload_jobs(id,user_id,filename)
                    VALUES('race-one',%s,'race.csv'),('race-two',%s,'race.csv')""",(self.uid,self.uid))
        errors=[]
        def run(job_id):
            try: app._process_upload_job(job_id,self.uid,'race.csv',b'race bytes',False)
            except Exception as exc: errors.append(exc)
        with patch.object(app,'parse_file_bytes',return_value=(rows,'Example card',None)), \
             patch.object(app,'assign_tags_with_ai',return_value=[app.review('Choose a category.')]):
            workers=[threading.Thread(target=run,args=(job_id,)) for job_id in ('race-one','race-two')]
            for worker in workers: worker.start()
            for worker in workers: worker.join()
        self.assertEqual(errors,[])
        results=[self.client.get(f'/api/upload/status/{job_id}').json()['result']
                 for job_id in ('race-one','race-two')]
        self.assertCountEqual([result['status'] for result in results],['ok','already_imported'])
        self.assertEqual(sum(bool(result.get('new_upload_id')) for result in results),1)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM transactions WHERE user_id=%s AND import_file='race.csv'",(self.uid,))
                self.assertEqual(cur.fetchone()[0],1)

    def test_same_transfer_on_distinct_bofa_accounts_stays_active(self):
        description='Online Banking transfer from CHK'
        args=('2026-03-30','Bank of America',650000,description)
        legacy=app.make_dedup_key(*args)
        def account_row(last4):
            return dict(transaction(description=description,amount=650000,source='Bank of America'),
                date='2026-03-30',account_key='bofa:'+last4,legacy_dedup_key=legacy,
                dedup_key=app.make_dedup_key(*args,account_key='bofa:'+last4))
        for name,last4 in [('joint.csv','5090'),('jim.csv','5191')]:
            job_id='account-'+last4
            with app.db() as conn:
                with conn.cursor() as cur:
                    cur.execute('INSERT INTO upload_jobs(id,user_id,filename) VALUES(%s,%s,%s)',
                                (job_id,self.uid,name))
            with patch.object(app,'parse_file_bytes',return_value=([account_row(last4)],'Bank of America',None)), \
                 patch.object(app,'assign_tags_with_ai',return_value=[app.review('Synthetic review.')]):
                app._process_upload_job(job_id,self.uid,name,name.encode(),False)
            self.assertEqual(self.client.get(f'/api/upload/status/{job_id}').json()['result']['new'],1)
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM transactions WHERE user_id=%s AND status='active' AND amount=650000",(self.uid,))
                self.assertEqual(cur.fetchone()[0],2)
                cur.execute("SELECT card_last4 FROM uploaded_files WHERE user_id=%s ORDER BY filename",(self.uid,))
                self.assertEqual({r[0] for r in cur.fetchall()},{'5090','5191'})

        # A legacy collision with no verified account is kept active for review.
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO transactions(user_id,date,description,amount,source,dedup_key,
                    status,import_file) VALUES(%s,'2026-03-30',%s,650000,'Bank of America',%s,
                    'active','old-unknown.csv')""",(self.uid,description,legacy))
                cur.execute("INSERT INTO upload_jobs(id,user_id,filename) VALUES('account-9142',%s,'trust.csv')",(self.uid,))
        with patch.object(app,'parse_file_bytes',return_value=([account_row('9142')],'Bank of America',None)), \
             patch.object(app,'assign_tags_with_ai',return_value=[app.review('Synthetic review.')]):
            app._process_upload_job('account-9142',self.uid,'trust.csv',b'trust bytes',False)
        result=self.client.get('/api/upload/status/account-9142').json()['result']
        self.assertEqual((result['new'],result['dupes'],result['possible_overlap']),(1,0,1))
        self.assertEqual(self.client.get('/api/transactions?status=review').json()['total'],3)

    def test_forced_legacy_bofa_reimport_skips_existing_row(self):
        content=b'old statement bytes'
        file_hash=hashlib.md5(content).hexdigest()
        args=('2026-03-30','Bank of America',650000,'Online Banking transfer from CHK')
        old_key=app.make_dedup_key(args[0],'BofA',args[2],args[3])
        new_key=app.make_dedup_key(*args,account_key='bofa:5090')
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO uploaded_files(user_id,filename,file_hash,source,tx_new)
                    VALUES(%s,'old-bofa.pdf',%s,'BofA',1)""",(self.uid,file_hash))
                cur.execute("""INSERT INTO transactions(user_id,date,description,amount,source,
                    dedup_key,status,import_file,manually_corrected) VALUES
                    (%s,'2026-03-30',%s,650000,'BofA',%s,'active','old-bofa.pdf',TRUE)""",
                    (self.uid,args[3],old_key))
                cur.execute("INSERT INTO upload_jobs(id,user_id,filename) VALUES('legacy-force',%s,'old-bofa.pdf')",(self.uid,))
        row=dict(transaction(description=args[3],amount=650000,source='Bank of America'),
                 date=args[0],account_key='bofa:5090',legacy_dedup_key=old_key,
                 legacy_dedup_keys=[app.make_dedup_key(*args),old_key],dedup_key=new_key)
        with patch.object(app,'parse_file_bytes',return_value=([row],'Bank of America',None)), \
             patch.object(app,'assign_tags_with_ai',return_value=[app.review('Synthetic review.')]):
            app._process_upload_job('legacy-force',self.uid,'old-bofa.pdf',content,True)
        result=self.client.get('/api/upload/status/legacy-force').json()['result']
        self.assertEqual((result['new'],result['dupes'],result['skipped']),(0,0,1))
        with app.db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*),BOOL_AND(manually_corrected) FROM transactions WHERE user_id=%s AND import_file='old-bofa.pdf'",(self.uid,))
                self.assertEqual(cur.fetchone(),(1,True))


if __name__=='__main__':unittest.main()
