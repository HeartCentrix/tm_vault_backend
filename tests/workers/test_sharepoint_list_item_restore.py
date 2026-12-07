"""SharePoint LIST ITEM restore always failed (2026-12-06): SHAREPOINT_LIST_ITEM rows went down the file
path and raised "no captured content" (a list row has no blob). The product never called
POST /sites/{site}/lists/{list}/items. A list row restores from its captured FieldValuesAsText ("columns"),
written only into the target list's writable text/choice/number/boolean/date columns."""
import asyncio
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"


def _main():
    name = "restore_worker_sp_list_item"
    if name not in sys.modules:
        sys.path.insert(0, str(_DIR))
        spec = importlib.util.spec_from_file_location(name, _DIR / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


G = "https://graph.microsoft.com/v1.0"
SUB = "host,sub-guid,web-guid"          # the (sub)site the list lives in, as the list pass records it

COLUMNS = {"value": [
    {"name": "Title", "text": {}},
    {"name": "Status", "choice": {}},
    {"name": "Score", "number": {}},
    {"name": "Done", "boolean": {}},
    {"name": "DueDate", "dateTime": {}},
    {"name": "My_x0020_Notes", "text": {}},
    {"name": "AssignedTo", "personOrGroup": {}},            # FVAT holds a display name: not writable
    {"name": "Total", "calculated": {}},
    {"name": "Created", "readOnly": True, "dateTime": {}},
    {"name": "Internal", "hidden": True, "text": {}},
    {"name": "Attachments", "boolean": {}},                 # writable per Graph's column list, still system
    {"name": "ContentType", "text": {}},
]}

FVAT = {
    "Title": "Ship it", "Status": "Open", "Score": "1,234.5", "Done": "Yes", "DueDate": "12/6/2026",
    "My_x005f_x0020_x005f_Notes": "free text", "AssignedTo": "Amit S", "Total": "9",
    "Created": "12/1/2026 9:00 AM", "Modified": "12/2/2026 9:00 AM", "Author": "A", "Editor": "B",
    "ID": "7", "Id": "7", "OData__x005f_UIVersionString": "3.0", "ContentType": "Item",
    "ContentTypeId": "0x01", "Attachments": "No", "Internal": "x", "FileRef": "/sites/s/Lists/T/7_.000",
    "odata.type": "SP.ListItem", "Title@odata.navigationLinkUrl": "x",
}

EXPECTED = {"Title": "Ship it", "Status": "Open", "Score": 1234.5, "Done": True, "DueDate": "2026-12-06",
            "My_x0020_Notes": "free text"}


def list_row(n="7", list_id="list-1", fvat=FVAT, **md):
    return SimpleNamespace(id=uuid.uuid4(), snapshot_id=None, item_type="SHAREPOINT_LIST_ITEM",
                           external_id=f"{list_id}:{n}", name="Ship it", blob_path=None,
                           folder_path="Site/lists/Tasks",
                           extra_data={"list_id": list_id, "list_name": "Tasks", "site_id": SUB,
                                       "source": "sp_rest", "template": "genericlist", "file": None,
                                       "columns": dict(fvat), **md})


class Graph:
    GRAPH_URL = G

    def __init__(self, fail_items=(), lists=()):
        self.posts, self.gets, self.puts = [], [], []
        self.fail_items, self.lists = set(fail_items), list(lists)

    async def _get(self, url, params=None):
        self.gets.append(url)
        if url.endswith("/columns"):
            return COLUMNS
        if url.endswith("/lists"):
            return {"value": self.lists}
        raise AssertionError("unexpected GET " + url)

    async def _post(self, url, payload, headers=None):
        self.posts.append((url, payload))
        if payload["fields"].get("Title") in self.fail_items:
            raise RuntimeError("400 Bad Request")
        return {"id": "new-1"}

    async def _put(self, url, content, headers=None):
        self.puts.append(url)
        return {}


def test_in_place_posts_writable_fields_to_the_original_list_and_counts_a_failure():
    main = _main()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="SHAREPOINT_SITE"),
                               external_id="host,root-guid,web-guid", extra_data={})
    ok, bad = list_row("7"), list_row("8", fvat={**FVAT, "Title": "Broken"})
    ok.snapshot_id = bad.snapshot_id = sid
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)

    graph = Graph(fail_items={"Broken"})

    async def graph_client(tenant):
        return graph
    worker.get_graph_client = graph_client
    result = asyncio.run(worker.restore_in_place(Session(), [ok, bad], {}, {}))

    assert (result["restored_count"], result["failed_count"]) == (1, 1)
    assert graph.posts[0] == (f"{G}/sites/{SUB}/lists/list-1/items", {"fields": EXPECTED})
    assert graph.puts == []                       # never the file path
    assert main.decide_restore_terminal_status("IN_PLACE", result).status.value == "PARTIAL"


def test_system_fields_are_dropped_even_when_the_target_lists_them_as_writable():
    fields = _main().RestoreWorker._sp_list_item_fields(FVAT, COLUMNS["value"])
    assert fields == EXPECTED
    for system in ("Id", "ID", "Created", "Modified", "Author", "Editor", "_UIVersionString", "ContentType",
                   "ContentTypeId", "Attachments", "FileRef", "odata.type", "AssignedTo", "Total", "Internal"):
        assert system not in fields


def test_another_site_restores_into_its_same_named_list():
    main = _main()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    graph = Graph(lists=[{"id": "other-docs", "displayName": "Documents"}, {"id": "other-tasks", "displayName": "Tasks"}])
    asyncio.run(worker._restore_sharepoint_list_item(graph, SimpleNamespace(external_id="host,root-guid,web-guid"),
                                                     list_row(), target_site_id="t-host,t-guid,t-web"))
    assert graph.posts == [(f"{G}/sites/t-host,t-guid,t-web/lists/other-tasks/items", {"fields": EXPECTED})]


def test_another_site_without_that_list_uses_the_original_list_id():
    main = _main()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    graph = Graph(lists=[{"id": "other-docs", "displayName": "Documents"}])
    asyncio.run(worker._restore_sharepoint_list_item(graph, SimpleNamespace(external_id="host,root-guid,web-guid"),
                                                     list_row(), target_site_id="t-host,t-guid,t-web"))
    assert [u for u, _ in graph.posts] == [f"{G}/sites/t-host,t-guid,t-web/lists/list-1/items"]


def test_a_library_row_without_bytes_stays_on_the_file_path():
    """A Site Pages / library file whose download failed is stored as SHAREPOINT_LIST_ITEM with its file
    metadata: it is a file, so it must not be POSTed as a list item (Graph rejects that for libraries)."""
    main = _main()
    site = SimpleNamespace(type=SimpleNamespace(value="SHAREPOINT_SITE"))
    assert main.RestoreWorker._is_sharepoint_list_row(list_row())
    assert not main.RestoreWorker._is_sharepoint_list_row(list_row(file={"Length": "10"}))
    assert not main.RestoreWorker._is_sharepoint_list_row(list_row(template="sitepages"))
    assert not main.RestoreWorker._is_sharepoint_list_row(list_row(template="documentlibrary"))
    assert not main.RestoreWorker._is_sharepoint_file(site, list_row())


def test_a_subsite_library_file_restores_into_the_subsites_library(monkeypatch):
    """The list pass walks subsites too: a list-pass library row's list id belongs to its own (sub)site, so an
    in-place restore resolving that list's drive on the resource's root site 404'd."""
    main = _main()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"

    async def nothing(*a, **k):
        return None

    monkeypatch.setattr(worker, "_replay_file_permissions", nothing)
    graph = Graph()

    async def get(url, params=None):
        graph.gets.append(url)
        return {"id": "drive-sub"}
    graph._get = get
    item = SimpleNamespace(item_type="SHAREPOINT_FILE", external_id="list-sa:7", name="logo.png", blob_path=None,
                           folder_path="Sub/lists/Site Assets", tenant_id="t", snapshot_id=None,
                           extra_data={"list_id": "list-sa", "site_id": SUB, "source": "sp_rest",
                                       "raw": {"content": b"bytes"}})
    asyncio.run(worker._restore_file_to_sharepoint(graph, SimpleNamespace(external_id="host,root-guid,web-guid"),
                                                   item, conflict_mode="OVERWRITE"))
    assert graph.gets == [f"{G}/sites/{SUB}/lists/list-sa/drive"]


def test_restore_to_another_site_resource_posts_list_rows_too():
    """"Restore to another site" (CROSS_RESOURCE) sent every row down the file path as well."""
    main = _main()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    src, dst, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    rows = {sid: SimpleNamespace(resource_id=src), src: SimpleNamespace(external_id="host,root-guid,web-guid"),
            dst: SimpleNamespace(id=dst, tenant_id=tid, type=SimpleNamespace(value="SHAREPOINT_SITE"),
                                 external_id="t-host,t-guid,t-web"),
            tid: SimpleNamespace(id=tid)}
    item = list_row()
    item.snapshot_id = sid

    class Session:
        async def get(self, model, key):
            return rows.get(key)

    graph = Graph(lists=[{"id": "other-tasks", "displayName": "Tasks"}])

    async def graph_client(tenant):
        return graph
    worker.get_graph_client = graph_client
    result = asyncio.run(worker.restore_cross_resource(Session(), [item], {}, {"targetResourceId": str(dst)}))
    assert (result["restored_count"], result["failed_count"]) == (1, 0)
    assert graph.posts == [(f"{G}/sites/t-host,t-guid,t-web/lists/other-tasks/items", {"fields": EXPECTED})]


# --- typed values (rows backed up with fields_raw) -------------------------------------------------------
TYPED_COLUMNS = [
    {"name": "Title", "text": {}},
    {"name": "Status", "choice": {}},
    {"name": "Tags", "choice": {"displayAs": "checkBoxes"}},
    {"name": "Score", "number": {}},
    {"name": "Price", "currency": {}},
    {"name": "Done", "boolean": {}},
    {"name": "DueDate", "dateTime": {}},
    {"name": "Notes", "text": {"allowMultipleLines": True}},
    {"name": "AssignedTo", "personOrGroup": {}},
    {"name": "Reviewers", "personOrGroup": {"allowMultipleSelection": True}},
    {"name": "Project", "lookup": {"listId": "projects", "columnName": "Title"}},
    {"name": "Related", "lookup": {"listId": "projects", "allowMultipleValues": True}},
    {"name": "Project_x003a_ID", "readOnly": True, "lookup": {"listId": "projects"}},
    {"name": "Website", "hyperlinkOrPicture": {}},
    {"name": "Category", "term": {}},
    {"name": "Author", "personOrGroup": {}},
    {"name": "Created", "readOnly": True, "dateTime": {}},
]
# A de-DE site: FieldValuesAsText is locale text the old path mis-parses (1.234,5 -> 1.2345; 06.12.2026 -> None).
TYPED_FVAT = {"Title": "Ship it", "Status": "Offen", "Score": "1.234,5", "Price": "3,00 €", "Done": "Nein",
              "DueDate": "06.12.2026", "Notes": "free text", "AssignedTo": "Amit S", "Project": "Apollo",
              "Website": "https://x.example, Home", "Category": "Ops", "Author": "A"}
RAW = {"Title": "Ship it", "Status": "Open", "Tags": ["a", "b"], "Score": 1234.5, "Price": 3.0, "Done": False,
       "DueDate": "2026-12-06T08:00:00Z", "AssignedToId": 12, "ReviewersId": [12, 13], "ProjectId": 4,
       "RelatedId": [5, 6], "Website": {"Description": "Home", "Url": "https://x.example"},
       "Category": {"Label": "Ops", "TermGuid": "t-1", "WssId": 3}, "AuthorId": 7, "Created": "2026-12-01T09:00:00Z"}
SCALARS = {"Title": "Ship it", "Status": "Open", "Tags@odata.type": "Collection(Edm.String)", "Tags": ["a", "b"],
           "Score": 1234.5, "Price": 3.0, "Done": False, "DueDate": "2026-12-06T08:00:00Z",
           "Notes": "free text"}          # Notes: no typed value captured (too long) -> its text, as before
REFERENCES = {"AssignedToLookupId": 12, "ReviewersLookupId@odata.type": "Collection(Edm.Int32)",
              "ReviewersLookupId": [12, 13], "ProjectLookupId": 4,
              "RelatedLookupId@odata.type": "Collection(Edm.Int32)", "RelatedLookupId": [5, 6]}
# Graph cannot write hyperlink / managed metadata: SharePoint REST ValidateUpdateListItem sets them afterwards.
REST_VALUES = [{"FieldName": "Website", "FieldValue": "https://x.example, Home"},
               {"FieldName": "Category", "FieldValue": "Ops|t-1;"}]


def test_typed_values_restore_every_column_type_on_the_same_site():
    fields, skipped, rest = _main().RestoreWorker._sp_list_item_typed_fields(TYPED_FVAT, RAW, TYPED_COLUMNS, same_site=True)
    assert fields == {**SCALARS, **REFERENCES}
    assert skipped == [] and rest == REST_VALUES


def test_on_another_site_person_and_lookup_ids_are_skipped_never_written_wrong():
    """Person ids index the source site collection's user list and lookup ids its lists: on another site the
    same ids name other people / rows. Rows backed up without logins cannot re-resolve them: skipped."""
    fields, skipped, rest = _main().RestoreWorker._sp_list_item_typed_fields(TYPED_FVAT, RAW, TYPED_COLUMNS, same_site=False)
    assert fields == SCALARS and rest == REST_VALUES
    assert sorted(skipped) == sorted([
        "AssignedTo (person: ids belong to the source site)", "Reviewers (person: ids belong to the source site)",
        "Project (lookup: ids belong to the source site)", "Related (lookup: ids belong to the source site)"])


AMIT = {"EMail": "amit@x.example", "Name": "i:0#.f|membership|amit@x.example", "Title": "Amit S"}
RAVI = {"EMail": "ravi@x.example", "Name": "i:0#.f|membership|ravi@x.example", "Title": "Ravi K"}
PEOPLE = {"AssignedTo": AMIT, "Reviewers": [AMIT, RAVI]}       # backup expands person columns (EMail/Name/Title)


def test_on_another_site_person_columns_restore_by_login():
    fields, skipped, rest = _main().RestoreWorker._sp_list_item_typed_fields(
        TYPED_FVAT, {**RAW, **PEOPLE}, TYPED_COLUMNS, same_site=False)
    assert fields == SCALARS
    assert rest == [{"FieldName": "AssignedTo", "FieldValue": '[{"Key": "i:0#.f|membership|amit@x.example"}]'},
                    {"FieldName": "Reviewers", "FieldValue": '[{"Key": "i:0#.f|membership|amit@x.example"}, '
                                                             '{"Key": "i:0#.f|membership|ravi@x.example"}]'},
                    *REST_VALUES]
    assert sorted(skipped) == ["Project (lookup: ids belong to the source site)",
                               "Related (lookup: ids belong to the source site)"]


def test_same_site_people_keep_their_ids_even_with_logins_captured():
    fields, _, rest = _main().RestoreWorker._sp_list_item_typed_fields(
        TYPED_FVAT, {**RAW, **PEOPLE}, TYPED_COLUMNS, same_site=True)
    assert fields == {**SCALARS, **REFERENCES} and rest == REST_VALUES


def test_multi_term_hyperlink_comma_and_email_only_person_formats():
    """REST returns a taxonomy Label as its WssId on some tenants: the label comes from FieldValuesAsText."""
    cols = [{"name": "Title", "text": {}}, {"name": "Topics", "term": {"allowMultipleValues": True}},
            {"name": "Link", "hyperlinkOrPicture": {}}, {"name": "Owner", "personOrGroup": {}}]
    raw = {"Title": "t", "Topics": [{"Label": "3", "TermGuid": "g-1", "WssId": 3}, {"Label": "4", "TermGuid": "g-2", "WssId": 4}],
           "Link": {"Description": "", "Url": "https://x.example/a,b"}, "OwnerId": 9, "Owner": {"EMail": "o@x.example"}}
    _, skipped, rest = _main().RestoreWorker._sp_list_item_typed_fields(
        {"Title": "t", "Topics": "Ops;Dev"}, raw, cols, same_site=False)
    assert skipped == []
    assert rest == [{"FieldName": "Topics", "FieldValue": "Ops|g-1;Dev|g-2;"},
                    {"FieldName": "Link", "FieldValue": "https://x.example/a,,b, https://x.example/a,,b"},
                    {"FieldName": "Owner", "FieldValue": '[{"Key": "o@x.example"}]'}]


WEB = "https://tenant.sharepoint.com/sites/t"


def _typed_graph(results=None, fail=None):
    graph = Graph()
    graph.validates = []

    async def get(url, params=None):
        graph.gets.append(url)
        if url.endswith("/columns"):
            return {"value": TYPED_COLUMNS}
        if url.endswith("/lists"):
            return {"value": [{"id": "t-tasks", "displayName": "Tasks"}]}
        assert params == {"$select": "webUrl"}, url
        return {"webUrl": WEB}

    async def validate(site_web_url, list_id, item_id, form_values):
        graph.validates.append((site_web_url, list_id, item_id, form_values))
        if fail:
            raise fail
        return results if results is not None else [
            {"FieldName": v["FieldName"], "HasException": False, "ErrorMessage": None} for v in form_values]
    graph._get = get
    graph.validate_update_sharepoint_list_item = validate
    return graph


def _worker():
    main = _main()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    return worker


def test_restore_posts_typed_fields_then_sets_the_rest_via_sharepoint_rest():
    graph = _typed_graph()
    skipped = asyncio.run(_worker()._restore_sharepoint_list_item(
        graph, SimpleNamespace(external_id="host,root-guid,web-guid"),
        list_row(fvat=TYPED_FVAT, fields_raw=RAW)))
    assert graph.posts == [(f"{G}/sites/{SUB}/lists/list-1/items", {"fields": {**SCALARS, **REFERENCES}})]
    assert graph.validates == [(WEB, "list-1", "new-1", REST_VALUES)]
    assert f"{G}/sites/{SUB}" in graph.gets and skipped == []


def test_one_rejected_column_is_noted_and_the_rest_still_restore():
    graph = _typed_graph(results=[
        {"FieldName": "Website", "HasException": False, "ErrorMessage": None},
        {"FieldName": "Category", "HasException": True, "ErrorMessage": "The term is not in this term set."}])
    skipped = asyncio.run(_worker()._restore_sharepoint_list_item(
        graph, SimpleNamespace(external_id="host,root-guid,web-guid"), list_row(fvat=TYPED_FVAT, fields_raw=RAW)))
    assert skipped == ["Category (SharePoint rejected it: The term is not in this term set.)"]


def test_a_failed_sharepoint_rest_call_is_noted_and_the_item_still_restores():
    graph = _typed_graph(fail=RuntimeError("403 Forbidden"))
    skipped = asyncio.run(_worker()._restore_sharepoint_list_item(
        graph, SimpleNamespace(external_id="host,root-guid,web-guid"), list_row(fvat=TYPED_FVAT, fields_raw=RAW)))
    assert len(graph.posts) == 1
    assert skipped == ["Website (SharePoint REST update failed)", "Category (SharePoint REST update failed)"]


def test_rows_without_rest_columns_never_call_sharepoint_rest():
    graph = _typed_graph()
    raw = {k: v for k, v in RAW.items() if k not in ("Website", "Category")}
    asyncio.run(_worker()._restore_sharepoint_list_item(
        graph, SimpleNamespace(external_id="host,root-guid,web-guid"), list_row(fvat=TYPED_FVAT, fields_raw=raw)))
    assert graph.validates == [] and graph.gets == [f"{G}/sites/{SUB}/lists/list-1/columns"]


def test_restore_job_reports_skipped_columns_without_failing_the_item():
    main = _main()
    worker = _worker()
    src, dst, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    rows = {sid: SimpleNamespace(resource_id=src), src: SimpleNamespace(external_id="host,root-guid,web-guid"),
            dst: SimpleNamespace(id=dst, tenant_id=tid, type=SimpleNamespace(value="SHAREPOINT_SITE"),
                                 external_id="t-host,t-guid,t-web"),
            tid: SimpleNamespace(id=tid)}
    item = list_row(fvat=TYPED_FVAT, fields_raw={**RAW, "AssignedTo": AMIT})
    item.snapshot_id = sid

    class Session:
        async def get(self, model, key):
            return rows.get(key)

    graph = _typed_graph()

    async def graph_client(tenant):
        return graph
    worker.get_graph_client = graph_client
    result = asyncio.run(worker.restore_cross_resource(Session(), [item], {}, {"targetResourceId": str(dst)}))
    assert (result["restored_count"], result["failed_count"]) == (1, 0)
    assert graph.posts == [(f"{G}/sites/t-host,t-guid,t-web/lists/t-tasks/items", {"fields": SCALARS})]
    assert [v["FieldName"] for v in graph.validates[0][3]] == ["AssignedTo", "Website", "Category"]
    assert any("Reviewers (person: ids belong to the source site)" in a and "AssignedTo" not in a
               for a in result["manual_actions"])


TERM_GUID = "dd0b6962-9844-5943-b3e9-d7e7ecc0cbf2"


def _rest_typed_graph(term_label):
    graph = _typed_graph()
    graph.field_reads, graph.term_reads = [], []
    original_get = graph._get

    async def get(url, params=None):
        response = await original_get(url, params)
        if url.endswith("/columns"):
            return {"value": [
                {"name": col["name"], "readOnly": False, "hidden": False}
                if col["name"] in {"Website", "Category"} else col
                for col in TYPED_COLUMNS
            ]}
        return response

    async def field_types(web_url, list_id):
        graph.field_reads.append((web_url, list_id))
        return {"Website": "URL", "Category": "TaxonomyFieldType"}

    async def term(web_url, term_guid):
        graph.term_reads.append((web_url, term_guid))
        return term_label

    graph._get = get
    graph.get_sharepoint_rest_field_types = field_types
    graph.get_sharepoint_taxonomy_label = term
    return graph


def test_restore_uses_rest_schema_for_missing_graph_facets_and_term_guid_for_numeric_label():
    graph, worker = _rest_typed_graph("Global"), _worker()
    resource = SimpleNamespace(external_id="host,root-guid,web-guid")
    raw = {**RAW, "Category": {"TermGuid": TERM_GUID, "Label": "7", "WssId": 7}}
    fvat = {**TYPED_FVAT, "Category": "7"}

    async def restore_both():
        return [await worker._restore_sharepoint_list_item(graph, resource, list_row(
            str(n), fvat=fvat, fields_raw=raw)) for n in (25, 26)]

    assert asyncio.run(restore_both()) == [[], []]
    assert graph.field_reads == [(WEB, "list-1")]
    assert graph.term_reads == [(WEB, TERM_GUID)]
    updates = [
        {"FieldName": "Website", "FieldValue": "https://x.example, Home"},
        {"FieldName": "Category", "FieldValue": f"Global|{TERM_GUID};"},
    ]
    assert [row[3] for row in graph.validates] == [updates, updates]
    assert all("Website" not in data["fields"] and "Category" not in data["fields"] for _, data in graph.posts)


def test_restore_keeps_the_link_and_reports_unresolved_taxonomy_without_sending_wssid_as_label():
    graph = _rest_typed_graph(None)
    raw = {**RAW, "Category": {"TermGuid": TERM_GUID, "Label": "7", "WssId": 7}}
    skipped = asyncio.run(_worker()._restore_sharepoint_list_item(
        graph, SimpleNamespace(external_id="host,root-guid,web-guid"),
        list_row(fvat={**TYPED_FVAT, "Category": "7"}, fields_raw=raw)))
    assert skipped == ["Category (taxonomy label unavailable)"]
    assert graph.validates[0][3] == [{"FieldName": "Website", "FieldValue": "https://x.example, Home"}]
    assert len(graph.posts) == 1


def test_missing_taxonomy_label_makes_a_created_list_row_partial():
    main, worker, graph = _main(), _worker(), _rest_typed_graph(None)
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="SHAREPOINT_SITE"),
                               external_id="host,root-guid,web-guid", extra_data={})
    raw = {**RAW, "Category": {"TermGuid": TERM_GUID, "Label": "7", "WssId": 7}}
    item = list_row(fvat={**TYPED_FVAT, "Category": "7"}, fields_raw=raw)
    item.snapshot_id = sid
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)

    async def graph_client(tenant):
        return graph

    worker.get_graph_client = graph_client
    result = asyncio.run(worker.restore_in_place(Session(), [item], {}, {}))
    assert result["restored_count"] == 1
    assert result["failed_count"] == 1
    assert main.decide_restore_terminal_status("IN_PLACE", result).status.value == "PARTIAL"
    assert any("Category (taxonomy label unavailable)" in msg for msg in result["manual_actions"])


def test_cross_site_checks_target_schema_and_resolves_terms_in_the_source_site_collection():
    graph, worker = _rest_typed_graph("Global"), _worker()
    target = "target,site,web"
    target_url = "https://tenant.sharepoint.com/sites/target"
    original_get = graph._get

    async def get(url, params=None):
        if url == f"{G}/sites/{target}":
            assert params == {"$select": "webUrl"}
            return {"webUrl": target_url}
        return await original_get(url, params)

    graph._get = get
    raw = {**RAW, "Category": {"TermGuid": TERM_GUID, "Label": "7", "WssId": 7}}
    skipped = asyncio.run(worker._restore_sharepoint_list_item(
        graph, SimpleNamespace(external_id="host,root-guid,web-guid"),
        list_row(fvat={**TYPED_FVAT, "Category": "7"}, fields_raw=raw), target_site_id=target,
    ))
    assert graph.field_reads == [(target_url, "t-tasks")]
    assert graph.term_reads == [(WEB, TERM_GUID)]
    assert graph.validates[0][0] == target_url
    assert graph.validates[0][3] == [
        {"FieldName": "Website", "FieldValue": "https://x.example, Home"},
        {"FieldName": "Category", "FieldValue": f"Global|{TERM_GUID};"},
    ]
    assert "Project (lookup: ids belong to the source site)" in skipped
    assert not _main()._sp_list_row_partially_restored(skipped)
