from collections.abc import Iterator
from datetime import datetime
from html.parser import HTMLParser
from typing import Self, TypeGuard
from urllib.parse import parse_qs, quote, urlsplit

from ..chains import DEFERRED_CHAIN_IDS
from ..config import Settings
from ..logging.types import Logger
from .http import BoundedClient
from .roster import Filename, parse_filename, parse_roster
from .stream import SourceError, decompress
from .types import Branch, FileKind, PublishedFile, identifier_key

_SOURCES: dict[str, tuple[str, str, str | None]] = {
    "shufersal": ("7290027600007", "shufersal", None),
    "rami-levy": ("7290058140886", "cerberus", "RamiLevi"),
    "yochananof": ("7290803800003", "cerberus", "yohananof"),
    "osher-ad": ("7290103152017", "cerberus", "osherad"),
    "tiv-taam": ("7290873255550", "cerberus", "TivTaam"),
    "keshet-teamim": ("7290785400000", "cerberus", "Keshet"),
    "victory": ("7290696200003", "laib", None),
    "mahsanei-hashuk": ("7290661400001", "laib", None),
    "hatzi-hinam": ("7290700100008", "hatzi", None),
}
_HOSTS: dict[str, str] = {
    "cerberus": "url.publishedprices.co.il",
    "laib": "laibcatalog.co.il",
    "hatzi": "shop.hazi-hinam.co.il",
    "shufersal": "prices.shufersal.co.il",
}
_SHUFERSAL_PRICE_FULL = 2
_SHUFERSAL_STORES = 5
_SHUFERSAL_MAX_REQUESTS = 64


def _is_object_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _parse_nonneg_int(value: object) -> int:
    if type(value) is int:
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    raise SourceError("INCOMPLETE_LISTING")


def _parse_cerberus_payload(raw: object) -> tuple[list[object], int]:
    if not _is_object_dict(raw):
        raise SourceError("INCOMPLETE_LISTING")
    if "aaData" not in raw or "iTotalDisplayRecords" not in raw or "iTotalRecords" not in raw:
        raise SourceError("INCOMPLETE_LISTING")
    rows = raw["aaData"]
    total = _parse_nonneg_int(raw["iTotalDisplayRecords"])
    all_total = _parse_nonneg_int(raw["iTotalRecords"])
    if not _is_object_list(rows) or not 0 <= total <= all_total:
        raise SourceError("INCOMPLETE_LISTING")
    return rows, total


def _extract_azure_links(links: list[str]) -> dict[str, str]:
    this_page: dict[str, str] = {}
    for url in links:
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or not parsed.hostname.endswith(".blob.core.windows.net")
        ):
            continue
        name = parsed.path.rsplit("/", 1)[-1]
        if parse_filename(name) is None:
            continue
        if name in this_page and this_page[name] != url:
            raise SourceError("INCOMPLETE_LISTING")
        this_page[name] = url
    return this_page


class _Page(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.csrf: str | None = None
        self.links: list[str] = []
        self.pages: set[int] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        fields = dict(attrs)
        name_attr = fields.get("name")
        if tag == "meta" and name_attr is not None and name_attr.lower() == "csrftoken":
            self.csrf = fields.get("content")
        if tag == "a":
            href = fields.get("href") or ""
            self.links.append(href)
            css_class = fields.get("class") or ""
            if "pagination-link" in css_class.split():
                page = parse_qs(urlsplit(href).query).get("p", [])
                if len(page) != 1 or not page[0].isascii() or not page[0].isdecimal():
                    raise SourceError("INCOMPLETE_LISTING")
                self.pages.add(int(page[0]))


class _ShufersalPage(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.links: list[str] = []
        self.pages: set[int] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "a":
            return
        href = dict(attrs).get("href") or ""
        self.links.append(href)
        parsed = urlsplit(href)
        if parsed.path.rstrip("/") != "/FileObject/UpdateCategory":
            return
        page = parse_qs(parsed.query).get("page")
        if page is None:
            return
        if len(page) != 1 or not page[0].isascii() or not page[0].isdecimal():
            raise SourceError("INCOMPLETE_LISTING")
        self.pages.add(int(page[0]))


class PublishedProvider:
    def __init__(
        self,
        chain: str,
        settings: Settings,
        deadline: float,
        logger: Logger | None = None,
        *,
        client: BoundedClient | None = None,
    ) -> None:
        if chain in DEFERRED_CHAIN_IDS:
            raise SourceError("SOURCE_DEFERRED")
        if chain not in _SOURCES or chain not in settings.enabled_chains:
            raise SourceError("CHAIN_DISABLED")
        if settings.feed(chain).chain_id != chain:
            raise SourceError("FEED_CHAIN_MISMATCH")
        self.chain = chain
        self.source_chain_id, self._family, self._username = _SOURCES[chain]
        self._base = "https://" + _HOSTS[self._family]
        self._limit = settings.provider_max_decompressed_bytes
        self._client = (
            client
            if client is not None
            else BoundedClient(
                allowed_hosts=frozenset({_HOSTS[self._family]}),
                allow_azure=self._family in ("hatzi", "shufersal"),
                timeout_seconds=settings.provider_timeout_seconds,
                max_bytes=self._limit,
                max_requests=(_SHUFERSAL_MAX_REQUESTS if self._family == "shufersal" else 40),
                deadline=deadline,
                logger=logger,
            )
        )
        self._client.deadline = min(self._client.deadline, deadline)
        self._csrf: str | None = None
        self._branches: tuple[Branch, ...] | None = None
        self._files: tuple[PublishedFile, ...] = ()
        self.roster_filename: str | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _login(self) -> None:
        page = _Page()
        page.feed(self._client.get(self._base + "/login").text)
        if not page.csrf or len(page.csrf) > 1024:
            raise SourceError("AUTH_FAILED")
        response = self._client.post(
            self._base + "/login/user",
            data={
                "r": "",
                "username": self._username,
                "password": "",
                "Submit": "Sign in",
                "csrftoken": page.csrf,
            },
        )
        page = _Page()
        page.feed(response.text)
        if response.url.path.startswith("/login") or not page.csrf or len(page.csrf) > 1024:
            raise SourceError("AUTH_FAILED")
        self._csrf = page.csrf

    def _cerberus(self, search: str) -> list[tuple[str, str]]:
        if self._csrf is None:
            self._login()
        found: list[tuple[str, str]] = []
        seen: set[str] = set()
        expected: int | None = None
        while True:
            response = self._client.post(
                self._base + "/file/json/dir",
                data={
                    "cd": "/",
                    "sSearch": search,
                    "iDisplayStart": len(found),
                    "iDisplayLength": 1000,
                    "csrftoken": self._csrf,
                },
            )
            try:
                raw_payload: object = response.json()
            except ValueError:
                raise SourceError("INCOMPLETE_LISTING") from None
            rows, total = _parse_cerberus_payload(raw_payload)
            if expected is None:
                expected = total
            if (
                total != expected
                or len(found) + len(rows) > total
                or (not rows and len(found) < total)
            ):
                raise SourceError("INCOMPLETE_LISTING")
            for row in rows:
                if not _is_object_dict(row):
                    raise SourceError("INCOMPLETE_LISTING")
                name = row.get("fname")
                if (
                    not isinstance(name, str)
                    or not name
                    or name in seen
                    or row.get("type") != "file"
                ):
                    raise SourceError("INCOMPLETE_LISTING")
                seen.add(name)
                found.append((name, self._base + "/file/d/" + quote(name, safe="")))
            if len(found) == total:
                return found

    def _laib(self) -> list[tuple[str, str]]:
        try:
            raw_rows: object = self._client.get(
                self._base + "/webapi/api/getfiles", params={"edi": self.source_chain_id}
            ).json()
        except ValueError:
            raise SourceError("INCOMPLETE_LISTING") from None
        if not _is_object_list(raw_rows):
            raise SourceError("INCOMPLETE_LISTING")
        found: list[tuple[str, str]] = []
        seen: set[str] = set()
        for row in raw_rows:
            name = row.get("fileName") if _is_object_dict(row) else None
            if not isinstance(name, str) or not name or name in seen:
                raise SourceError("INCOMPLETE_LISTING")
            seen.add(name)
            found.append(
                (name, f"{self._base}/webapi/{self.source_chain_id}/{quote(name, safe='')}")
            )
        return found

    def _shufersal(self, category: int) -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []
        seen: set[str] = set()
        page = 1
        last = 1
        while page <= last:
            document = _ShufersalPage()
            document.feed(
                self._client.get(
                    self._base + "/FileObject/UpdateCategory",
                    params={"catID": category, "storeId": 0, "page": page},
                ).text
            )
            if any(value < 1 for value in document.pages):
                raise SourceError("INCOMPLETE_LISTING")
            if page == 1:
                last = max(document.pages) if document.pages else 1
            elif document.pages:
                if max(document.pages) > last or (page < last and last not in document.pages):
                    raise SourceError("INCOMPLETE_LISTING")
            elif page < last:
                raise SourceError("INCOMPLETE_LISTING")
            this_page = _extract_azure_links(document.links)
            if not this_page:
                raise SourceError("INCOMPLETE_LISTING")
            for name, url in this_page.items():
                if name in seen:
                    raise SourceError("INCOMPLETE_LISTING")
                seen.add(name)
                found.append((name, url))
            page += 1
        return found

    def _hatzi(self, kind: str) -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []
        seen: set[str] = set()
        page = 1
        last = 1
        while page <= last:
            document = _Page()
            document.feed(
                self._client.get(self._base + "/Prices", params={"t": kind, "p": page}).text
            )
            if page not in document.pages or any(value < 1 for value in document.pages):
                raise SourceError("INCOMPLETE_LISTING")
            last = max(last, max(document.pages))
            this_page = _extract_azure_links(document.links)
            if not this_page:
                raise SourceError("INCOMPLETE_LISTING")
            for name, url in this_page.items():
                if name in seen:
                    raise SourceError("INCOMPLETE_LISTING")
                seen.add(name)
                found.append((name, url))
            page += 1
        return found

    def _list_portal_files(self) -> list[tuple[str, str]]:
        if self._family == "cerberus":
            return self._cerberus("Stores") + self._cerberus("PriceFull")
        if self._family == "laib":
            return self._laib()
        if self._family == "shufersal":
            return self._shufersal(_SHUFERSAL_PRICE_FULL) + self._shufersal(_SHUFERSAL_STORES)
        return self._hatzi("3") + self._hatzi("1")

    def _parse_listed_refs(self, listed: list[tuple[str, str]]) -> list[tuple[Filename, str, str]]:
        refs: list[tuple[Filename, str, str]] = []
        for name, url in listed:
            ref = parse_filename(name)
            if ref is None:
                if name.lower().startswith(
                    (
                        "pricefull" + self.source_chain_id,
                        "stores" + self.source_chain_id,
                        "storesfull" + self.source_chain_id,
                    )
                ):
                    raise SourceError("INVALID_FILENAME")
                continue
            if ref.source_chain_id == self.source_chain_id:
                refs.append((ref, name, url))
        return refs

    def _match_price_files(
        self, branches: tuple[Branch, ...], refs: list[tuple[Filename, str, str]]
    ) -> list[PublishedFile]:
        by_key = {
            (identifier_key(b.identity.subchain_id), identifier_key(b.identity.store_id)): b
            for b in branches
        }
        by_store: dict[str, list[Branch]] = {}
        for branch in branches:
            by_store.setdefault(identifier_key(branch.identity.store_id), []).append(branch)
        files: list[PublishedFile] = []
        for ref, name, url in refs:
            if ref.kind != FileKind.PRICE_FULL or ref.store_id is None:
                continue
            store = identifier_key(ref.store_id)
            if ref.subchain_id is None:
                matches = by_store.get(store, [])
                branch = matches[0] if len(matches) == 1 else None
            else:
                branch = by_key.get((identifier_key(ref.subchain_id), store))
            if branch is not None:
                files.append(
                    PublishedFile(branch.identity, FileKind.PRICE_FULL, name, url, ref.published_at)
                )
        return files

    def _inventory(self) -> None:
        if self._branches is not None:
            return
        refs = self._parse_listed_refs(self._list_portal_files())
        stores: list[tuple[datetime, str, str]] = []
        for ref, name, url in refs:
            if ref.kind != FileKind.STORES:
                continue
            if ref.published_at is None:
                raise SourceError("MISSING_SOURCE_TIME")
            stores.append((ref.published_at, name, url))
        if not stores:
            raise SourceError("NO_STORES")
        latest = max(stores, key=lambda item: (item[0], item[1]))
        xml = decompress(self._client.get(latest[2]).content, limit=self._limit)
        aliases = {"1": "000"} if self.chain in ("yochananof", "tiv-taam") else {}
        branches = parse_roster(
            xml,
            chain_id=self.chain,
            source_chain_id=self.source_chain_id,
            subchain_aliases=aliases,
            max_bytes=self._limit,
        )
        files = self._match_price_files(branches, refs)
        if not files:
            raise SourceError("NO_PRICE_FULL")
        self._branches = branches
        self._files = tuple(files)
        self.roster_filename = latest[1]

    def list_branches(self) -> tuple[Branch, ...]:
        self._inventory()
        if self._branches is None:
            raise SourceError("NO_STORES")
        return self._branches

    def iter_files(self) -> Iterator[PublishedFile]:
        self._inventory()
        return iter(self._files)

    def download(self, file: PublishedFile) -> bytes:
        if file not in self._files:
            raise SourceError("UNLISTED_FILE")
        return self._client.get(file.source_url).content
