import sys
from datetime import datetime


types = {'view', 'click', 'add_to_cart', 'purchase', 'refund'}
for line in sys.stdin:
    try:
        event_id, user_id, kind, produced_at, amount = line.strip().split(',')
        if int(event_id) < 1 or int(user_id) < 1 or kind not in types:
            raise ValueError
        datetime.strptime(produced_at, '%Y-%m-%dT%H:%M:%SZ')
        amount = int(amount)
    except ValueError:
        sys.stderr.write('reporter:counter:Events,BadRows,1\n')
        continue
    sys.stdout.write('%s\t1\t%d\n' % (kind, amount))
