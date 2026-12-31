---
"@malloy-publisher/skills": patch
---

A blocked optimize run says so in the results app, and its scripts run on every Python 3.11

- `R candidate` and the other commands that check a model's declared tables no longer fail on Python 3.11.0 to 3.11.3. The same check now reads the starting model when the model is in a subfolder of its repository.
- When an `R` command fails with an error of its own, the run is stored as blocked with the error. The app lists it under "Needs a person" until the run gets past it. `R end` takes `--why` to say why a run was stopped.
- A run is no longer called lost while its commands are still storing rows. One nothing was heard of for two hours never reads as running.
- The Latency page shows the options a simulation scored before any change has written one.
- The Overview page sends its slowest query last, and its "Answers right" part no longer waits for latency queries.
