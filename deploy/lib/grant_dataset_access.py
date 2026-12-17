"""Grant a BigQuery dataset-scoped role through dataset access entries.

`bq add-iam-policy-binding --dataset` is allowlist-gated (live refusal,
2026-08-27), so dataset-scoped least-privilege grants go through the
standard access-entry surface instead. Idempotent: an existing entry is left
untouched. Roles map dataEditor -> WRITER and dataViewer -> READER; service
accounts bind as userByEmail, principalSet members as iamMember. One call
makes one or more grants, each a --dataset/--member/--role triple, in the
order given through one client.
"""
from __future__ import annotations

import argparse
import sys

ROLE_MAP = {
    "roles/bigquery.dataEditor": "WRITER",
    "roles/bigquery.dataViewer": "READER",
}


def entry_for(member: str, role: str):
    from google.cloud.bigquery import AccessEntry

    dataset_role = ROLE_MAP[role]
    if member.startswith("serviceAccount:") or member.startswith("user:"):
        return AccessEntry(dataset_role, "userByEmail", member.split(":", 1)[1])
    if member.startswith("principalSet://") or member.startswith("principal://"):
        return AccessEntry(dataset_role, "iamMember", member)
    raise SystemExit(f"unsupported member form: {member}")


def grant(client, project: str, dataset: str, member: str, role: str) -> str:
    wanted = entry_for(member, role)
    ds = client.get_dataset(f"{project}.{dataset}")
    for existing in ds.access_entries:
        if (
            existing.role == wanted.role
            and existing.entity_type == wanted.entity_type
            and existing.entity_id == wanted.entity_id
        ):
            return "exists"
    ds.access_entries = list(ds.access_entries) + [wanted]
    client.update_dataset(ds, ["access_entries"])
    return "granted"


def main(argv: list[str] | None = None) -> int:
    """Make each --dataset/--member/--role triple's grant, in the order given.

    The three flags repeat, one of each per grant. Each grant reads its dataset
    again, so two grants on one dataset both end in its entries. The first
    failure stops the call with the grants before it made.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--dataset", required=True, action="append")
    parser.add_argument("--member", required=True, action="append")
    parser.add_argument("--role", required=True, action="append", choices=sorted(ROLE_MAP))
    args = parser.parse_args(argv)
    if not len(args.dataset) == len(args.member) == len(args.role):
        parser.error("--dataset, --member and --role must occur equally often, once per grant")
    from google.cloud import bigquery

    client = bigquery.Client(project=args.project)
    for dataset, member, role in zip(args.dataset, args.member, args.role):
        outcome = grant(client, args.project, dataset, member, role)
        print(f"dataset access {outcome}: {role} on {args.project}:{dataset}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
