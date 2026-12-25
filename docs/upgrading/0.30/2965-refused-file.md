---
section: operators
breaking: yes
situation: A published version refused a model file (`MODEL_REFUSED`), and the file compiles again
before: the next manifest bind that recompiled the version served the file again
after: the file stays refused until the version loads again, so that its build plan is derived with the file
action: send `POST …/versions/{v}/checks` with `mode: refused`, or restart
---
