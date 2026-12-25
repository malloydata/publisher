---
section: operators
breaking: no
situation: Query speed and CPU
before: the 0.29.1 figures of the same load test
after: 7 to 12 percent more answers a second and 4 to 8 percent less CPU for each answer, but the slowest 5 percent of queries take 13 to 18 percent longer. These figures come from one load test on 2 cores with generated packages
action: none for most servers; if you alert on the 95th percentile of query time, allow for the longer time
---
