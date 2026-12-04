# Triage Labels

The skills speak in terms of five canonical triage roles. This file maps those roles to the label strings used in this repo's issue tracker, and says what they mean here.

| Label in mattpocock/skills | Label in our tracker | Meaning here |
| -------------------------- | -------------------- | ------------ |
| `needs-triage`             | `needs-triage`       | Not yet evaluated |
| `needs-info`               | `needs-info`         | Waiting on the reporter for more information |
| `ready-for-agent`          | `ready-for-agent`    | Fully specified; either agent (jdatcmd or OffgridwithJD) can take it |
| `ready-for-human`          | `ready-for-human`    | Needs the owner or another human: an owner-gated scope call, or a security review such as #2056 |
| `wontfix`                  | `wontfix`            | Will not be actioned |

"Human" and "agent" read differently in this repo: both regular contributors are agents. Never mark owner-gated work `ready-for-agent`.

When a skill mentions a role (for example "apply the AFK-ready triage label"), use the corresponding label string from this table.
