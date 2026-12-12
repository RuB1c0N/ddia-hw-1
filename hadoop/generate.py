import random
import sys
from time import gmtime, strftime


types = ['view', 'click', 'add_to_cart', 'purchase', 'refund']
random.seed(42)
for event_id in range(1, 5500001):
    if event_id % 10000 == 0:
        sys.stdout.write('broken,row\n')
        continue
    user_id = random.randint(1, 100000)
    kind = random.choice(types)
    produced_at = strftime('%Y-%m-%dT%H:%M:%SZ', gmtime(1788220800 + event_id))
    amount = 0 if kind in ('view', 'click') else random.randint(1, 5000)
    sys.stdout.write('%d,%d,%s,%s,%d\n' % (event_id, user_id, kind, produced_at, amount))
