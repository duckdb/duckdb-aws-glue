"""Forwards Glue requests to moto, except on a fault_* database, where a request fails with the Glue error the fault
assigns to it: GetTables on fault_access_denied* / fault_invalid_input* fails outright, while CreateDatabase and
CreateTable of fault_already_exists* are forwarded (so the object does exist afterwards) and then answered with
AlreadyExistsException, as Glue answers a client that lost the race to create the same object. What the other client
created differs from what was asked for, so a test can tell the winner from a replacement: the database carries the
description 'created by another client', a table one more column 'created_by_another_client', a view reads 'SELECT 2
AS one'. An UpdateTable on a fault_concurrent_update* database is preceded by another client's update, which sets the
table parameter 'changed_by_another_client', and is then refused with ConcurrentModificationException if its VersionId
is not the table's current one, as Glue does (moto ignores VersionId); without a VersionId it is forwarded and
overwrites the other client's change. On a fault_statistics_race* database only an UpdateTable that sets numRows to a
count races so, one that removes it is forwarded. On a fault_archive_counted* database an UpdateTable without
SkipArchive is refused with InvalidInputException, so a test tells which updates keep a table version. A
BatchCreatePartition on a fault_partition_elsewhere* database is preceded by another client's registration of the same
partitions at '<location>_by_another_client', so that each is refused with AlreadyExistsException while its files are
not where Glue points. A BatchCreatePartition on a fault_noncanonical_values* database registers each value with a
leading '0', as another engine may spell an integer ('01' for 1). A GetTables on a fault_slow_listing* database is
forwarded only after SLOW_LISTING_SECONDS, as AWS Glue takes a while. A BatchDeletePartition on a fault_partition_dropped*
database is preceded by another client's drop of the same partitions, so that Glue reports each as
EntityNotFoundException. A BatchCreatePartition on a fault_slow_partitions* database is forwarded only after
SLOW_PARTITIONS_SECONDS, so a statement timeout lands while partitions are registered; one on a
fault_recreated_during_write* database finds the table dropped and created again by another client, and then fails
with InternalServiceException, so the write that registers them fails with a table that is no longer its own. A
request on a fault_throttled* database is answered with ThrottlingException on its first attempt (the SDK's
amz-sdk-request header) and forwarded when the SDK retries it. A GetTables with an Expression on a fault_paged_listing*
database is answered with a NextToken, and its next page holds no tables, as AWS Glue filters a database's tables page
by page; on a fault_paged_listing_late* database its first page holds none either, as for tables that sort onto a later
page."""

import argparse
import http.client
import json
import time
import uuid
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# GetTables on a database with this prefix fails with this error, nothing is forwarded
LISTING_FAULTS = {"fault_access_denied": "AccessDeniedException", "fault_invalid_input": "InvalidInputException"}
# a table with this prefix is one Lake Formation does not let the caller describe: GetTable on it fails with
# AccessDeniedException, and GetTables leaves it out
DENIED_TABLE_PREFIX = "fault_denied_"
# GetPartitions with an Expression on a table with this prefix fails with InvalidInputException, as Glue refuses one
REFUSED_EXPRESSION_PREFIX = "fault_refused_expression"
# CreateDatabase / CreateTable on a database with this prefix is forwarded and then reported as lost to another client
RACED_CREATE_PREFIX = "fault_already_exists"
# UpdateTable on a database with this prefix races another client's update of the same table
RACED_UPDATE_PREFIX = "fault_concurrent_update"
# UpdateTable on a database with this prefix races another client's update when it sets numRows to a count
RACED_STATISTICS_PREFIX = "fault_statistics_race"
# UpdateTable without SkipArchive on a database with this prefix is refused
ARCHIVE_COUNTED_PREFIX = "fault_archive_counted"
# the first attempt of a request on a database with this prefix is throttled, its retries are not
THROTTLED_PREFIX = "fault_throttled"
# BatchCreatePartition on a database with this prefix is forwarded after a delay
SLOW_PARTITIONS_PREFIX = "fault_slow_partitions"
SLOW_PARTITIONS_SECONDS = 4
# GetTables on a database with this prefix is forwarded after a delay
SLOW_LISTING_PREFIX = "fault_slow_listing"
SLOW_LISTING_SECONDS = 0.1
# a filtered GetTables on a database with this prefix gets one more, empty page, as AWS Glue gives
PAGED_LISTING_PREFIX = "fault_paged_listing"
# ... and on one with this prefix, its first page is empty too
PAGED_LATE_PREFIX = "fault_paged_listing_late"
# BatchCreatePartition on a database with this prefix finds its table recreated by another client, and then fails
RECREATED_PREFIX = "fault_recreated_during_write"
# BatchCreatePartition on a database with this prefix races another client registering the partitions elsewhere
RACED_PARTITION_PREFIX = "fault_partition_elsewhere"
# BatchCreatePartition on a database with this prefix registers each value with a leading '0'
NONCANONICAL_PREFIX = "fault_noncanonical_values"
# BatchDeletePartition on a database with this prefix races another client dropping the partitions
RACED_DROP_PREFIX = "fault_partition_dropped"
# the TableInput fields of a Table that GetTable returns
TABLE_INPUT_FIELDS = ("Name", "Description", "Owner", "Retention", "StorageDescriptor", "PartitionKeys",
                      "ViewOriginalText", "ViewExpandedText", "TableType", "Parameters", "TargetTable")
NOT_FORWARDED = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade", "content-length",
                 "server", "date"}


def parse_request(body):
    try:
        return json.loads(body or b"{}")
    except ValueError:
        return {}


def request_database(target, request):
    if target == "AWSGlue.CreateDatabase":
        return request.get("DatabaseInput", {}).get("Name", "")
    return request.get("DatabaseName", "")


def listing_error(target, database):
    if target != "AWSGlue.GetTables":
        return None
    return next((error for prefix, error in LISTING_FAULTS.items() if database.startswith(prefix)), None)


def is_denied_table(target, request):
    return target == "AWSGlue.GetTable" and request.get("Name", "").startswith(DENIED_TABLE_PREFIX)


def without_denied_tables(data):
    result = json.loads(data)
    result["TableList"] = [t for t in result.get("TableList", []) if not t["Name"].startswith(DENIED_TABLE_PREFIX)]
    return json.dumps(result).encode()


def is_paged_listing(target, database, request):
    return target == "AWSGlue.GetTables" and database.startswith(PAGED_LISTING_PREFIX) and "Expression" in request


def as_next_page(data, request, database):
    result = json.loads(data)
    if "NextToken" in request or database.startswith(PAGED_LATE_PREFIX):
        result["TableList"] = []
    if "NextToken" not in request:
        result["NextToken"] = "next-page"
    return json.dumps(result).encode()


def is_raced_create(target, database):
    return target in ("AWSGlue.CreateDatabase", "AWSGlue.CreateTable") and database.startswith(RACED_CREATE_PREFIX)


def as_other_clients_object(target, request):
    """The object the other client created: the same name, a definition the losing client did not ask for."""
    if target == "AWSGlue.CreateDatabase":
        request["DatabaseInput"]["Description"] = "created by another client"
    elif request.get("TableInput", {}).get("TableType") == "VIRTUAL_VIEW":
        request["TableInput"]["ViewOriginalText"] = "SELECT 2 AS one"
        request["TableInput"]["ViewExpandedText"] = "SELECT 2 AS one"
    else:
        columns = request["TableInput"].setdefault("StorageDescriptor", {}).setdefault("Columns", [])
        columns.append({"Name": "created_by_another_client", "Type": "int"})
    return json.dumps(request).encode()


def is_throttled(database, sdk_request):
    attempts = (sdk_request or "").replace(" ", "").split(";")
    return database.startswith(THROTTLED_PREFIX) and "attempt=1" in attempts


def is_raced_update(target, database, request):
    if target != "AWSGlue.UpdateTable":
        return False
    if database.startswith(RACED_STATISTICS_PREFIX):
        return request.get("TableInput", {}).get("Parameters", {}).get("numRows", "").isdigit()
    return database.startswith(RACED_UPDATE_PREFIX)


def keeps_table_version(target, database, request):
    return (target == "AWSGlue.UpdateTable" and database.startswith(ARCHIVE_COUNTED_PREFIX)
            and not request.get("SkipArchive", False))


def is_slow_partitions(target, database):
    return target == "AWSGlue.BatchCreatePartition" and database.startswith(SLOW_PARTITIONS_PREFIX)


def is_slow_listing(target, database):
    return target == "AWSGlue.GetTables" and database.startswith(SLOW_LISTING_PREFIX)


def is_recreated_during_write(target, database):
    return target == "AWSGlue.BatchCreatePartition" and database.startswith(RECREATED_PREFIX)


def is_raced_partition_create(target, database):
    return target == "AWSGlue.BatchCreatePartition" and database.startswith(RACED_PARTITION_PREFIX)


def is_raced_partition_drop(target, database):
    return target == "AWSGlue.BatchDeletePartition" and database.startswith(RACED_DROP_PREFIX)


def is_noncanonical_create(target, database):
    return target == "AWSGlue.BatchCreatePartition" and database.startswith(NONCANONICAL_PREFIX)


def with_noncanonical_values(request):
    """The partitions as another engine registers them: each value with a leading '0'."""
    for partition in request.get("PartitionInputList", []):
        partition["Values"] = ["0" + value for value in partition.get("Values", [])]
    return json.dumps(request).encode()


def as_other_clients_partitions(request):
    """The partitions the other client registered: the same values, at another location."""
    other = json.loads(json.dumps(request))
    for partition in other.get("PartitionInputList", []):
        descriptor = partition.setdefault("StorageDescriptor", {})
        descriptor["Location"] = descriptor.get("Location", "").rstrip("/") + "_by_another_client"
    return json.dumps(other).encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.relay()

    def do_POST(self):
        self.relay()

    def relay(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        target = self.headers.get("X-Amz-Target")
        request = parse_request(body)
        database = request_database(target, request)
        error = listing_error(target, database)
        if not error and is_denied_table(target, request):
            error = "AccessDeniedException"
        if (not error and target == "AWSGlue.GetPartitions" and request.get("Expression")
                and request.get("TableName", "").startswith(REFUSED_EXPRESSION_PREFIX)):
            error = "InvalidInputException"
        if not error and is_throttled(database, self.headers.get("amz-sdk-request")):
            error = "ThrottlingException"
        if not error and keeps_table_version(target, database, request):
            error = "InvalidInputException"
        if error:
            self.reply_error(error)
            return
        if is_slow_partitions(target, database):
            time.sleep(SLOW_PARTITIONS_SECONDS)
        if is_slow_listing(target, database):
            time.sleep(SLOW_LISTING_SECONDS)
        if is_recreated_during_write(target, database):
            self.recreate_as_other_client(database, request["TableName"])
            self.reply_error("InternalServiceException")
            return
        if is_raced_update(target, database, request):
            current_version = self.update_as_other_client(database, request["TableInput"]["Name"])
            if "VersionId" in request and request["VersionId"] != current_version:
                self.reply_error("ConcurrentModificationException")
                return
        if is_raced_partition_create(target, database):
            status, _, data = self.forward(target, as_other_clients_partitions(request))
            if status != 200:
                raise RuntimeError(f"BatchCreatePartition as another client failed: {data!r}")
        if is_raced_partition_drop(target, database):
            status, _, data = self.forward(target, body)
            if status != 200:
                raise RuntimeError(f"BatchDeletePartition as another client failed: {data!r}")
        if is_noncanonical_create(target, database):
            body = with_noncanonical_values(request)
        raced = is_raced_create(target, database)
        if raced:
            body = as_other_clients_object(target, request)
        status, headers, data = self.forward(target, body)
        if raced and status == 200:
            # the object exists now, but as far as this client can tell another client created it first
            self.reply_error("AlreadyExistsException")
            return
        if target == "AWSGlue.GetTables" and status == 200:
            data = without_denied_tables(data)
        if is_paged_listing(target, database, request) and status == 200:
            data = as_next_page(data, request, database)
        self.reply(status, headers, data)

    def forward(self, target, body):
        upstream = http.client.HTTPConnection(self.server.upstream.hostname, self.server.upstream.port, timeout=60)
        try:
            # moto takes the account from the credentials and does not check the signature
            headers = {k: v for k, v in self.headers.items() if k.lower() not in NOT_FORWARDED}
            headers["X-Amz-Target"] = target
            upstream.request(self.command, self.path, body=body, headers=headers)
            response = upstream.getresponse()
            data = response.read()
        finally:
            upstream.close()
        return response.status, [(k, v) for k, v in response.getheaders() if k.lower() not in NOT_FORWARDED], data

    def get_table(self, database, name):
        status, _, data = self.forward("AWSGlue.GetTable",
                                       json.dumps({"DatabaseName": database, "Name": name}).encode())
        if status != 200:
            raise RuntimeError(f"GetTable {database}.{name} failed: {data!r}")
        return json.loads(data)["Table"]

    def update_as_other_client(self, database, name):
        """Change the table as another client would, returns the VersionId the change left it at."""
        table = self.get_table(database, name)
        table_input = {field: table[field] for field in TABLE_INPUT_FIELDS if field in table}
        table_input.setdefault("Parameters", {})["changed_by_another_client"] = "true"
        status, _, data = self.forward("AWSGlue.UpdateTable",
                                       json.dumps({"DatabaseName": database, "TableInput": table_input}).encode())
        if status != 200:
            raise RuntimeError(f"UpdateTable {database}.{name} failed: {data!r}")
        return self.get_table(database, name)["VersionId"]

    def recreate_as_other_client(self, database, name):
        """Drop the table and create it again, as another client would: a table of the same name, created later."""
        table = self.get_table(database, name)
        table_input = {field: table[field] for field in TABLE_INPUT_FIELDS if field in table}
        status, _, data = self.forward("AWSGlue.DeleteTable",
                                       json.dumps({"DatabaseName": database, "Name": name}).encode())
        if status != 200:
            raise RuntimeError(f"DeleteTable {database}.{name} failed: {data!r}")
        # a later CreateTime than the dropped table's, even where it is kept to the second
        time.sleep(1.1)
        status, _, data = self.forward("AWSGlue.CreateTable",
                                       json.dumps({"DatabaseName": database, "TableInput": table_input}).encode())
        if status != 200:
            raise RuntimeError(f"CreateTable {database}.{name} failed: {data!r}")

    def reply_error(self, error):
        payload = json.dumps({"__type": error, "Message": "injected by glue_fault_proxy"}).encode()
        headers = [("Content-Type", "application/x-amz-json-1.1"), ("x-amzn-ErrorType", error)]
        self.reply(400, headers + [("x-amzn-RequestId", str(uuid.uuid4()))], payload)

    def reply(self, status, headers, body):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=5556)
    parser.add_argument("--upstream", default="http://localhost:5555")
    args = parser.parse_args()
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    server.upstream = urllib.parse.urlsplit(args.upstream)
    server.serve_forever()


if __name__ == "__main__":
    main()
