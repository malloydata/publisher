---
"@malloy-publisher/app": patch
---

A report's Code view leads back to the report

On a report's page, "View code" opens the report's file in the Code view. That view's switch read Model / Code, and Model opened the file's sources and fields, not the report, so the browser's back button was the only way back. For a report's file the switch now reads Report / Code, and Report opens the report, on the version on screen. The breadcrumb's last crumb there names the report and opens it too. Any other `.malloy` file keeps Model / Code and its own name in the breadcrumb.
