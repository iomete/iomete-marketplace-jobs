# Managed Catalog Audit - Useful Commands

```bash
python -m unittest discover -s test -v
python job.py --help
python job.py
python job.py -v --rule external-target-resolution
```

`python job.py` (without `--help`) reads `/etc/configs/application.conf`, or the file named by
`APP_CONFIG_PATH` (see `conf/application.conf` for the shape), and resolves each environment's token
from the env var its `token-env-var` names. `-v` also lists unchanged ONGOING findings; `--rule`
limits the terminal rule details only.
