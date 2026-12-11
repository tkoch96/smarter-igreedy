"""Export HERMES forward traceroutes (one partition) to JSONL.  usage: run_export.py DAY OUT [--dry]"""
import sys, json, gzip, time, concurrent.futures
from google.cloud import bigquery
day, out = sys.argv[1], sys.argv[2]
sql = open(sys.argv[0].rsplit('/', 1)[0] + '/hermes_paths.sql').read() if '/' in sys.argv[0] else open('hermes_paths.sql').read()
c = bigquery.Client(project='mlab-collaboration')
params = [bigquery.ScalarQueryParameter('day', 'DATE', day)]
dry = c.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False, query_parameters=params))
gib = dry.total_bytes_processed / 2**30
print('dry run: %.1f GiB  ~$%.2f on-demand list, billed to mlab-collaboration, partition_date=%s' % (gib, gib / 1024 * 6.25, day), flush=True)
if '--dry' in sys.argv:
    sys.exit(0)
job = c.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params, job_timeout_ms=1_800_000))
t0 = time.time(); n = 0
with gzip.open(out + '.tmp', 'wt') as f:
    for row in job.result(page_size=20000):
        d = dict(row)
        d['hops'] = [dict(h) for h in d['hops']]
        f.write(json.dumps(d, default=str) + '\n'); n += 1
        if n % 100000 == 0:
            print('%d rows %.0fs' % (n, time.time() - t0), flush=True)
import os; os.replace(out + '.tmp', out)
print('rows %d, billed %.1f GiB, %.0fs' % (n, (job.total_bytes_billed or 0) / 2**30, time.time() - t0))
