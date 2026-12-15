---
"@malloy-publisher/skills": patch
---

The intro to Publisher starts from the model, and the optimization app reads plainly

- **intro-to-publisher.** Lab 1 now goes raw data, model, report, questions, data app, access rules. The
  tour bar at the top of Publisher says what to do at each step, as a short numbered list, and shows a
  working line while the agent builds. The agent asks for kinds of fields, not fixed names; ties each
  search match back to the field's `#(doc)`; never sends the person to open a file; and stops after
  Lab 1 until asked to start Lab 2. Lab 2 follows the optimization app's own guided walk-through.
- **malloy-html-data-apps.** Every data card's ⓘ shows its Malloy and the SQL it ran. Chart points
  open from a distance and show a ring. Table columns keep a gap. `?check=1` ignores `null` inside
  code. The template's placeholder title is "Your app's name".
- **eval-loop (the history app).** The Overview is one before and after: the first measurement and the
  latest, one number each, averaged over tries, with the over-time chart under it. A measurement, an
  answer and a question each lead with the story: the question, the answer beside the right answer,
  what search returned for each field the answer needed. "Show me around" walks one real question
  from wrong to right, and one slow query made fast, on the app's own pages. The model behind the
  app no longer reports the measurement before the latest kept change as the latest, counts a chosen
  set of tables once, and keeps a change that was not kept off the model's line.
