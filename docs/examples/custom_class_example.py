"""Example class template for custom ETL sync logic."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Dict, List

import requests


@dataclass
class RepoSyncConfig:
    organization: str
    project_id: str


class CustomClass:
    def __init__(self, config: RepoSyncConfig, session: requests.Session | None = None):
        self.config = config
        self.session = session or requests.Session()

    def get_repositories(self) -> List[Dict[str, Any]]:
        url = (
            "https://dev.azure.com/"
            f"{self.config.organization}/{self.config.project_id}"
            "/_apis/git/repositories?api-version=7.0"
        )
        resp = self.session.get(url)
        resp.raise_for_status()
        return resp.json().get("value", [])

    def sync_commits(self) -> int:
        repositories = self.get_repositories()
        logging.info("Total repositories found: %s", len(repositories))
        # TODO: implement sync logic for commits here.
        return len(repositories)


def run_example() -> None:
    config = RepoSyncConfig(organization="your-org", project_id="your-project")
    syncer = CustomClass(config)
    syncer.sync_commits()
