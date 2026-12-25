---
section: operators
breaking: yes
situation: `--check` on a package whose build plan could not be derived
before: a warning, so it passes unless set to fail on warnings
after: an error (`build-plan-unavailable`), so it exits 1; the package still loads when served
action: fix the file the finding or the server log names
check: Run 0.30.0's `--check` on each package your CI checks.
---
