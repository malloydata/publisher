---
section: operators
breaking: no
situation: The time to publish a version while the server answers queries
before: 6.5 s in our load test, when clients send the next query without a pause and fill the main thread
after: 12.5 s in the same test, about twice as long. At set rates of up to 250 queries a second a publish takes the same time as on 0.29.1
action: none at a set rate; if your clients send queries without a pause, allow a publish more time, or publish when the server is less busy
---
