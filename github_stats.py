#!/usr/bin/python3

import asyncio
import os
from typing import Dict, List, Optional, Set, Tuple, Any, cast

import aiohttp
import requests


# GitHub aborts a GraphQL query that runs longer than 10 seconds with an HTML
# 502. Each repository node also fetches its languages, so 100 owned plus 100
# contributed repositories per page went past that limit.
REPOS_PAGE_SIZE = 25
GRAPHQL_ATTEMPTS = 5


###############################################################################
# Main Classes
###############################################################################


class Queries(object):
    """
    Class with functions to query the GitHub GraphQL (v4) API and the REST (v3)
    API. Also includes functions to dynamically generate GraphQL queries.
    """

    def __init__(
        self,
        username: str,
        access_token: str,
        session: aiohttp.ClientSession,
        max_connections: int = 10,
    ):
        self.username = username
        self.access_token = access_token
        self.session = session
        self.semaphore = asyncio.Semaphore(max_connections)

    async def query(self, generated_query: str) -> Dict:
        """
        Make a request to the GraphQL API using the authentication token from
        the environment
        Transient failures (5xx, non-JSON bodies, responses without data) are
        retried with backoff. Once retries are exhausted, raise instead of
        returning an empty result, so a run never commits zeroed-out images.
        :param generated_query: string query to be sent to the API
        :return: decoded GraphQL JSON output
        """
        headers = {
            "Authorization": f"Bearer {self.access_token}",
        }
        last_error = ""
        for attempt in range(1, GRAPHQL_ATTEMPTS + 1):
            try:
                async with self.semaphore:
                    async with self.session.post(
                        "https://api.github.com/graphql",
                        headers=headers,
                        json={"query": generated_query},
                    ) as r_async:
                        if r_async.status != 200:
                            last_error = f"HTTP {r_async.status}"
                        else:
                            result = await r_async.json()
                            if isinstance(result, dict) and result.get("data"):
                                return result
                            # Only log error types: messages can name
                            # private repositories and the logs are public.
                            errors = (result or {}).get("errors") or []
                            types = sorted({e.get("type", "?") for e in errors})
                            last_error = f"no data, error types {types}"
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                last_error = type(e).__name__
            print(
                f"GraphQL query attempt {attempt}/{GRAPHQL_ATTEMPTS} "
                f"failed: {last_error}"
            )
            if attempt < GRAPHQL_ATTEMPTS:
                await asyncio.sleep(2**attempt)
        raise RuntimeError(
            f"GraphQL query failed after {GRAPHQL_ATTEMPTS} attempts: {last_error}"
        )

    async def query_rest(self, path: str, params: Optional[Dict] = None) -> Dict:
        """
        Make a request to the REST API
        :param path: API path to query
        :param params: Query parameters to be passed to the API
        :return: deserialized REST JSON output
        """

        for _ in range(15):
            headers = {
                "Authorization": f"token {self.access_token}",
            }
            if params is None:
                params = dict()
            if path.startswith("/"):
                path = path[1:]
            try:
                async with self.semaphore:
                    r_async = await self.session.get(
                        f"https://api.github.com/{path}",
                        headers=headers,
                        params=tuple(params.items()),
                    )
                if r_async.status == 202:
                    # print(f"{path} returned 202. Retrying...")
                    print(f"A path returned 202. Retrying...")
                    await asyncio.sleep(2)
                    continue

                result = await r_async.json()
                if result is not None:
                    return result
            except Exception as e:
                print(f"aiohttp failed for rest query: {e}")
                # Fall back on non-async requests
                try:
                    async with self.semaphore:
                        r_requests = requests.get(
                            f"https://api.github.com/{path}",
                            headers=headers,
                            params=tuple(params.items()),
                        )
                        if r_requests.status_code == 202:
                            print(f"A path returned 202. Retrying...")
                            await asyncio.sleep(2)
                            continue
                        elif r_requests.status_code == 200:
                            return r_requests.json()
                except Exception as e_fallback:
                    print(f"requests fallback failed: {e_fallback}")
        # print(f"There were too many 202s. Data for {path} will be incomplete.")
        print("There were too many 202s. Data for this repository will be incomplete.")
        return dict()

    @staticmethod
    def repos_overview(
        contrib_cursor: Optional[str] = None,
        owned_cursor: Optional[str] = None,
        ignore_forked_repos: bool = False,
    ) -> str:
        """
        :return: GraphQL query with overview of user repositories
        """
        is_fork_filter = "isFork: false," if ignore_forked_repos else ""
        owned_query = ""
        if owned_cursor != "done":
            after_owned = "null" if owned_cursor is None else f'"{owned_cursor}"'
            owned_query = f"""
    repositories(
        first: {REPOS_PAGE_SIZE},
        orderBy: {{
            field: UPDATED_AT,
            direction: DESC
        }},
        {is_fork_filter}
        after: {after_owned}
    ) {{
      pageInfo {{
        hasNextPage
        endCursor
      }}
      nodes {{
        nameWithOwner
        isArchived
        isPrivate
        stargazers {{
          totalCount
        }}
        forkCount
        languages(first: 10, orderBy: {{field: SIZE, direction: DESC}}) {{
          edges {{
            size
            node {{
              name
              color
            }}
          }}
        }}
      }}
    }}"""

        contrib_query = ""
        if contrib_cursor != "done":
            after_contrib = "null" if contrib_cursor is None else f'"{contrib_cursor}"'
            contrib_query = f"""
    repositoriesContributedTo(
        first: {REPOS_PAGE_SIZE},
        includeUserRepositories: false,
        orderBy: {{
            field: UPDATED_AT,
            direction: DESC
        }},
        contributionTypes: [
            COMMIT,
            PULL_REQUEST,
            REPOSITORY,
            PULL_REQUEST_REVIEW
        ]
        after: {after_contrib}
    ) {{
      pageInfo {{
        hasNextPage
        endCursor
      }}
      nodes {{
        nameWithOwner
        isArchived
        isPrivate
        stargazers {{
          totalCount
        }}
        forkCount
        languages(first: 10, orderBy: {{field: SIZE, direction: DESC}}) {{
          edges {{
            size
            node {{
              name
              color
            }}
          }}
        }}
      }}
    }}"""

        return f"""{{
  viewer {{
    login,
    name,
    {owned_query}
    {contrib_query}
  }}
}}
"""

    @staticmethod
    def contrib_years() -> str:
        """
        :return: GraphQL query to get all years the user has been a contributor
        """
        return """
query {
  viewer {
    contributionsCollection {
      contributionYears
    }
  }
}
"""

    @staticmethod
    def contribs_by_year(year: str) -> str:
        """
        :param year: year to query for
        :return: portion of a GraphQL query with desired info for a given year
        """
        return f"""
    year{year}: contributionsCollection(
        from: "{year}-01-01T00:00:00Z",
        to: "{int(year) + 1}-01-01T00:00:00Z"
    ) {{
      contributionCalendar {{
        totalContributions
      }}
    }}
"""

    @classmethod
    def all_contribs(cls, years: List[str]) -> str:
        """
        :param years: list of years to get contributions for
        :return: query to retrieve contribution information for all user years
        """
        by_years = "\n".join(map(cls.contribs_by_year, years))
        return f"""
query {{
  viewer {{
    {by_years}
  }}
}}
"""


class Stats(object):
    """
    Retrieve and store statistics about GitHub usage.
    """

    def __init__(
        self,
        username: str,
        access_token: str,
        session: aiohttp.ClientSession,
        exclude_repos: Optional[Set] = None,
        exclude_langs: Optional[Set] = None,
        ignore_forked_repos: bool = False,
    ):
        self.username = username
        self._ignore_forked_repos = ignore_forked_repos
        self._exclude_repos = set() if exclude_repos is None else exclude_repos
        self._exclude_langs = set() if exclude_langs is None else exclude_langs
        self.queries = Queries(username, access_token, session)

        self._name: Optional[str] = None
        self._stargazers: Optional[int] = None
        self._forks: Optional[int] = None
        self._total_contributions: Optional[int] = None
        self._languages: Optional[Dict[str, Any]] = None
        self._repos: Optional[Set[str]] = None
        self._lines_changed: Optional[Tuple[int, int]] = None
        self._views: Optional[int] = None

    async def to_str(self) -> str:
        """
        :return: summary of all available statistics
        """
        languages = await self.languages_proportional
        formatted_languages = "\n  - ".join(
            [f"{k}: {v:0.4f}%" for k, v in languages.items()]
        )
        lines_changed = await self.lines_changed
        return f"""Name: {await self.name}
Stargazers: {await self.stargazers:,}
Forks: {await self.forks:,}
All-time contributions: {await self.total_contributions:,}
Repositories with contributions: {len(await self.repos)}
Lines of code added: {lines_changed[0]:,}
Lines of code deleted: {lines_changed[1]:,}
Lines of code changed: {lines_changed[0] + lines_changed[1]:,}
Project page views: {await self.views:,}
Languages:
  - {formatted_languages}"""

    async def get_stats(self) -> None:
        """
        Get lots of summary statistics using one big query. Sets many attributes
        """
        self._stargazers = 0
        self._forks = 0
        self._languages = dict()
        self._repos = set()

        exclude_langs_lower = {x.lower() for x in self._exclude_langs}

        next_owned = None
        next_contrib = None
        while True:
            raw_results = await self.queries.query(
                Queries.repos_overview(
                    owned_cursor=next_owned,
                    contrib_cursor=next_contrib,
                    ignore_forked_repos=self._ignore_forked_repos,
                )
            )
            raw_results = raw_results if raw_results is not None else {}

            self._name = (raw_results.get("data") or {}).get("viewer", {}).get("name", None)
            if self._name is None:
                self._name = (
                    (raw_results.get("data") or {})
                    .get("viewer", {})
                    .get("login", "No Name")
                )

            contrib_repos = (
                (raw_results.get("data") or {})
                .get("viewer", {})
                .get("repositoriesContributedTo", {})
            )
            owned_repos = (
                (raw_results.get("data") or {})
                .get("viewer", {})
                .get("repositories", {})
            )

            repos = []
            if next_owned != "done":
                repos += owned_repos.get("nodes", [])
            if not self._ignore_forked_repos and next_contrib != "done":
                repos += contrib_repos.get("nodes", [])

            for repo in repos:
                if repo is None:
                    continue
                name = repo.get("nameWithOwner")
                if name in self._repos or name in self._exclude_repos:
                    continue
                if repo.get("isArchived"):
                    continue
                if repo.get("isPrivate"):
                    continue
                self._repos.add(name)
                self._stargazers += (repo.get("stargazers") or {}).get("totalCount", 0)
                self._forks += repo.get("forkCount") or 0

                for lang in (repo.get("languages") or {}).get("edges", []):
                    name = (lang.get("node") or {}).get("name", "Other")
                    languages = await self.languages
                    if name.lower() in exclude_langs_lower:
                        continue
                    if name in languages:
                        languages[name]["size"] += lang.get("size") or 0
                        languages[name]["occurrences"] += 1
                    else:
                        languages[name] = {
                            "size": lang.get("size") or 0,
                            "occurrences": 1,
                            "color": (lang.get("node") or {}).get("color"),
                        }

            has_next_owned = owned_repos.get("pageInfo", {}).get("hasNextPage", False)
            has_next_contrib = contrib_repos.get("pageInfo", {}).get("hasNextPage", False)

            if has_next_owned:
                next_owned = owned_repos.get("pageInfo", {}).get("endCursor", next_owned)
            else:
                next_owned = "done"

            if not self._ignore_forked_repos and has_next_contrib:
                next_contrib = contrib_repos.get("pageInfo", {}).get("endCursor", next_contrib)
            else:
                next_contrib = "done"

            if next_owned == "done" and (self._ignore_forked_repos or next_contrib == "done"):
                break

        # TODO: Improve languages to scale by number of contributions to
        #       specific filetypes
        langs_total = sum([v.get("size", 0) for v in self._languages.values()])
        for k, v in self._languages.items():
            v["prop"] = 100 * (v.get("size", 0) / langs_total) if langs_total > 0 else 0

    @property
    async def name(self) -> str:
        """
        :return: GitHub user's name (e.g., Jacob Strieb)
        """
        if self._name is not None:
            return self._name
        await self.get_stats()
        assert self._name is not None
        return self._name

    @property
    async def stargazers(self) -> int:
        """
        :return: total number of stargazers on user's repos
        """
        if self._stargazers is not None:
            return self._stargazers
        await self.get_stats()
        assert self._stargazers is not None
        return self._stargazers

    @property
    async def forks(self) -> int:
        """
        :return: total number of forks on user's repos
        """
        if self._forks is not None:
            return self._forks
        await self.get_stats()
        assert self._forks is not None
        return self._forks

    @property
    async def languages(self) -> Dict:
        """
        :return: summary of languages used by the user
        """
        if self._languages is not None:
            return self._languages
        await self.get_stats()
        assert self._languages is not None
        return self._languages

    @property
    async def languages_proportional(self) -> Dict:
        """
        :return: summary of languages used by the user, with proportional usage
        """
        if self._languages is None:
            await self.get_stats()
            assert self._languages is not None

        return {k: v.get("prop", 0) for (k, v) in self._languages.items()}

    @property
    async def repos(self) -> Set[str]:
        """
        :return: list of names of user's repos
        """
        if self._repos is not None:
            return self._repos
        await self.get_stats()
        assert self._repos is not None
        return self._repos

    @property
    async def total_contributions(self) -> int:
        """
        :return: count of user's total contributions as defined by GitHub
        """
        if self._total_contributions is not None:
            return self._total_contributions

        self._total_contributions = 0
        try:
            contrib_collection = (
                ((await self.queries.query(Queries.contrib_years())).get("data") or {})
                .get("viewer", {})
                .get("contributionsCollection")
            )
            years = (contrib_collection or {}).get("contributionYears", [])
            by_year = (
                ((await self.queries.query(Queries.all_contribs(years))).get("data") or {})
                .get("viewer", {})
                .values()
            )
            for year in by_year:
                self._total_contributions += (year or {}).get("contributionCalendar", {}).get(
                    "totalContributions", 0
                )
        except Exception as e:
            print(f"Error querying total contributions: {e}")
        return cast(int, self._total_contributions)

    @property
    async def lines_changed(self) -> Tuple[int, int]:
        """
        :return: count of total lines added, removed, or modified by the user
        """
        if self._lines_changed is not None:
            return self._lines_changed

        async def fetch_lines(repo):
            try:
                r = await self.queries.query_rest(f"/repos/{repo}/stats/contributors")
                if not isinstance(r, list):
                    return 0, 0
                add, dlt = 0, 0
                for author_obj in r:
                    if not isinstance(author_obj, dict) or not isinstance(
                        author_obj.get("author", {}), dict
                    ):
                        continue
                    author = author_obj.get("author", {}).get("login", "")
                    if author != self.username:
                        continue

                    for week in author_obj.get("weeks", []):
                        add += (week or {}).get("a") or 0
                        dlt += (week or {}).get("d") or 0
                return add, dlt
            except Exception as e:
                print(f"Error processing lines_changed for {repo}: {e}")
                return 0, 0

        tasks = [fetch_lines(repo) for repo in await self.repos]
        results = await asyncio.gather(*tasks)

        additions = sum(r[0] for r in results)
        deletions = sum(r[1] for r in results)

        self._lines_changed = (additions, deletions)
        return self._lines_changed

    @property
    async def views(self) -> int:
        """
        Note: only returns views for the last 14 days (as-per GitHub API)
        :return: total number of page views the user's projects have received
        """
        if self._views is not None:
            return self._views

        async def fetch_views(repo):
            try:
                r = await self.queries.query_rest(f"/repos/{repo}/traffic/views")
                if not isinstance(r, dict):
                    return 0
                total = 0
                for view in r.get("views", []):
                    total += (view or {}).get("count") or 0
                return total
            except Exception as e:
                print(f"Error processing traffic views for {repo}: {e}")
                return 0

        tasks = [fetch_views(repo) for repo in await self.repos]
        results = await asyncio.gather(*tasks)

        self._views = sum(results)
        return self._views


###############################################################################
# Main Function
###############################################################################


async def main() -> None:
    """
    Used mostly for testing; this module is not usually run standalone
    """
    access_token = os.getenv("ACCESS_TOKEN")
    user = os.getenv("GITHUB_ACTOR")
    if access_token is None or user is None:
        raise RuntimeError(
            "ACCESS_TOKEN and GITHUB_ACTOR environment variables cannot be None!"
        )
    async with aiohttp.ClientSession() as session:
        s = Stats(user, access_token, session)
        print(await s.to_str())


if __name__ == "__main__":
    asyncio.run(main())
