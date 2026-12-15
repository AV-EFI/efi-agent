# Troubleshooting

## Before anything is sent

`submit` checks all records first. When a check fails it lists the problems
in the form `RECORD POINTER: MESSAGE` and stops:

```text
ERROR efi_agent.submit: The records failed the checks (1 diagnostics, 1 invalid records, 2 dependants); nothing submitted
ERROR efi_agent.submit:   Manifestation.manifestation-4711-1 /has_primary_title/type: primary title type is 'PreferredTitle', expected one of ('TitleProper', 'SuppliedDevisedTitle')
```

*Dependants* are records that would be left incomplete if the invalid ones
were dropped, such as the work of a rejected manifestation. Fix the records
in your export, or drop them with `avefi-validate --remove-invalid FILE`
and deliver the rest.

| Message | Cause | What to do |
|---|---|---|
| `primary title type is 'PreferredTitle', expected one of ('TitleProper', 'SuppliedDevisedTitle')` | A manifestation or item uses the title type of works | Use `TitleProper` or `SuppliedDevisedTitle` |
| `no items associated with avefi:WorkVariant …` | A new work has no manifestation with an item | Deliver its manifestations and items in the same run |
| `no items associated with avefi:Manifestation …` | A new manifestation has no item | Add an item or leave the manifestation out |
| `no valid dependants for …` | A record only had dependants that were rejected | Fix the rejected records |
| `unresolvable reference: …` | A reference to a local identifier that is in none of the input files | Add the record or deliver both files together |
| `access status is Removed but the item has no AVefi PID` | An item marked as withdrawn was never registered | Leave it out |
| `record names the placeholder issuer …` | `described_by` names `https://w3id.org/avefi/issuer/unspecified` | Use your own ISIL or leave `described_by` out |
| `… Field required` | A required field such as `is_manifestation_of` is missing | Add it |
| `Identifier … is used by more than one record` | Two records share a local identifier | Make the identifiers unique |
| `N connected records … exceed the submission limits` | More than 2000 records point to each other | Contact the AVefi team; such groups have to be delivered in steps |

## While submitting

| Message | Cause | What to do |
|---|---|---|
| `Choose the API with --env testbed or --env production (or give --api-url)` | Neither `--env` nor `--api-url` is set | Add `--env testbed` to try a delivery, `--env production` for the real one |
| `… must start with https://, otherwise the password would be sent unencrypted` | `--api-url` or `EFI_AGENT_API_URL` uses `http://` | Use `--env` instead, or an `https://` address |
| `API rejected the credentials` | Wrong user name or password, or the handle is not enabled for submissions | Check `EFI_AGENT_USERNAME` (the handle, e.g. `21.11155/TIB`) and the password |
| `API queue is full (Provider queue limit reached), waiting` | Your institution has 100 submissions or 500 MiB waiting at the API | Nothing; `submit` waits and continues |
| `Submission N rejected: …` | The API found invalid records `submit` did not catch, e.g. because the API uses a newer version of the checks | Read the listed problems, fix them, run the same command again |
| `API not reachable (…), retrying` / `HTTP 503 …, retrying` | Network problem or maintenance | `submit` retries five times; afterwards run the command again |
| `Submission N failed: … (retry_exhausted)` | The handle system was not available for too long | Run the command again; finished records are updated, the rest created |
| `Submission N failed: … (invalid_payload)` | The API could not process a record it had accepted | Contact the AVefi team with the token from the state file |
| `N submissions are still being processed` | The run ended while the API was still working (`--no-wait`, `--timeout` or an interruption) | Run `efi-agent status` with the same journal, or the same `submit` command again |

## A record got two PIDs

This happens when a record is delivered again without the journal of the
first delivery, or with a changed local identifier. Contact the AVefi team
with both PIDs; until AVefi can merge them, add the PID you want to keep as
`avefi:AVefiResource` identifier to the record so further deliveries update
it.
