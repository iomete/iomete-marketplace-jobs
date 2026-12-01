# Example config file

Rules to ignore specific assets during the sync process.

A catalog property rule uses the key as saved on the catalog, such as `iomete.governance.index`. The job looks it up
in the Spark settings it opens the catalog with, where it sits as `spark.sql.catalog.<catalog>.<key>`. A rule may also
give that full key, which then applies to that catalog only.

```json
{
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
