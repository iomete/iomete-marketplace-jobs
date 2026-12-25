# Example config file

The job reads its config from `/etc/configs/application.json`. Without that file it syncs every catalog.

- `inclusion_rules.catalogs.names`: sync only these catalogs. Leave it out, or empty, to sync every catalog.
- `exclusion_rules`: rules to ignore specific assets during the sync process.

The inclusion list narrows the catalogs first. Every exclusion rule (`catalogs.names`, `catalogs.filter_by_properties` and `default_rule`) then still runs, so exclusion always wins. For example, an included catalog with `iomete.governance.index=false` is never synced, and the run logs a warning about it.


Catalog names match exactly, case included. An included catalog this job cannot sync (unknown, or in a private domain not owned or not launched with) is logged as a warning, and the run fails when none of them can be synced. A config file that cannot be parsed, or has an unknown key inside a rule, also fails the run instead of falling back to the defaults. An empty file is treated like a missing one.

Taking a catalog out of the inclusion list (or adding it to the exclusion list) does not remove what was already synced for it. The data catalog only marks tables deleted in a catalog the run visits, so a catalog the job no longer visits keeps its last synced metadata, and it stays searchable.

A catalog property rule uses the key as saved on the catalog, such as `iomete.governance.index`. The job looks it up
in the Spark settings it opens the catalog with, where it sits as `spark.sql.catalog.<catalog>.<key>`. A rule may also
give that full key, which then applies to that catalog only. Keys outside the catalog's own settings, such as
`spark.hadoop.*`, are not matched.

For a catalog the job was launched with (every catalog in a private domain, and usually most catalogs elsewhere), those
are the settings the job got when its run was created. Runs scheduled through Prefect get fresh settings each run. A
job scheduled on Kubernetes (the legacy flow) keeps the settings from when it was last saved, so a catalog property
changed later only applies once the job is saved again.

```json
{
  "inclusion_rules": {
    "catalogs": {
      "names": ["my_catalog"]
    }
  },
  "exclusion_rules": {
    "catalogs": {
      "names": [
        "sandbox_dev",
        "legacy_warehouse",
        "user_personal_spaces"
      ],
      "filter_by_properties": {
        "iomete.governance.index": "false"
      }
    },
    "schemas": {
      "filter_by_properties": {
        "iomete.governance.index": "false"
      }
    },
    "tables": {
      "filter_by_properties": {
        "iomete.governance.index": "false",
        "hidden": "true"
      }
    },
    "default_rule": {
      "filter_by_properties": {
        "iomete.governance.index": "false"
      }
    }
  }
}
```
