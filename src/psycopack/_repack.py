# TODO:
# 1. Due to the way the backfilling works, it may affect the correlation of a
#    certain field. TODO: Investigate if doing it the "repack" way is better in
#    such cases.
# 2. Add support for tables with fk in other schemas.
import datetime
import typing
from collections import defaultdict

from . import (
    _commands,
    _cur,
    _identifiers,
    _introspect,
    _partition,
    _registry,
    _sync_strategy,
    _tracker,
)
from . import _psycopg as psycopg


class BasePsycopackError(Exception):
    pass


class TableDoesNotExist(BasePsycopackError):
    pass


class TableIsEmpty(BasePsycopackError):
    pass


class InheritedTable(BasePsycopackError):
    pass


class TableHasTriggers(BasePsycopackError):
    pass


class PrimaryKeyNotFound(BasePsycopackError):
    pass


class CompositePrimaryKey(BasePsycopackError):
    pass


class UnsupportedPrimaryKey(BasePsycopackError):
    pass


class InvalidPrimaryKeyTypeForConversion(BasePsycopackError):
    pass


class ColumnDoesNotExist(BasePsycopackError):
    pass


class InvalidColumnTypeForConversion(BasePsycopackError):
    pass


class InvalidStageForReset(BasePsycopackError):
    pass


class InvalidIndexes(BasePsycopackError):
    pass


class ReferringForeignKeyInDifferentSchema(BasePsycopackError):
    pass


class DeferrableUniqueConstraint(BasePsycopackError):
    pass


class PartitioningForTableWithReferringFKs(BasePsycopackError):
    pass


class NoCreateAndUsagePrivilegeOnSchema(BasePsycopackError):
    pass


class NotTableOwner(BasePsycopackError):
    pass


class NoReferringTableOwnership(BasePsycopackError):
    pass


class NoReferencesPrivilege(BasePsycopackError):
    pass


class PostBackfillBatchCallback(typing.Protocol):
    def __call__(
        self, batch: _introspect.BackfillBatch, /
    ) -> None: ...  # pragma: no cover


class Psycopack:
    """
    Class for operating a full table copy-and-swap (Psycopack) process.

    This class can be used in two different ways:

    - Calling Psycopack(...).full(): This will operate a repack from beginning
      to end without any intervention. This is a good choice if all you want is
      to repack a table.

    - Calling each of the public functions individually to pace-out or
      customise the repacking process. The public functions are:

        1. pre_validate(): Checks if the table can be processed by Psycopack at
           all.
        2. setup_repacking(): Create the copy function, trigger, table, and
           also setup the backfill log table. The backfill log table controls
           the backfilling process. If you want to customise the layout of
           the final table, e.g., change the id from INT to BIGINT, or add an
           exclusion constraint, you can perform the required ALTER TABLE
           command after this step.
        3. backfill(): Performs the backfilling using the backfill log table
           to control backfilling.
        4. sync_schemas(): Recreates all the indexes, constraints, and
           referring foreign keys in the copy table. This step is performed
           after the backfill as to speed up writes against the table.
        5. swap(): This effectively swaps the tables. The original (now old)
           table will be kept in sync via triggers, in case the swap process
           needs to be reverted.
        6. revert_swap(): Reverts the swap above. Useful if something went
           wrong.
        7. clean_up(): Drops the old table. This is non-recoverable. Make
           sure you only call this once you validated the table has been
           repacked adequately.

    - Additional: Reset routines.
        1. reset(): Drops all internal objects created by Psycopack and leaves
           the database in the same state it was before running any of the
           Psycopack functions above.
    """

    def __init__(
        self,
        *,
        table: str,
        batch_size: int,
        conn: psycopg.Connection,
        cur: _cur.Cursor,
        convert_pk_to_bigint: bool = False,
        columns_to_convert_to_bigint: typing.Sequence[str] = (),
        post_backfill_batch_callback: PostBackfillBatchCallback | None = None,
        lock_timeout: datetime.timedelta = datetime.timedelta(seconds=10),
        schema: str = "public",
        allow_empty: bool = False,
        skip_permissions_check: bool = False,
        sync_strategy: _sync_strategy.SyncStrategy = _sync_strategy.SyncStrategy.DIRECT_TRIGGER,
        change_log_batch_size: int | None = None,
        partition_config: _partition.PartitionConfig | None = None,
    ) -> None:
        self.conn = conn
        self.cur = cur
        self.introspector = _introspect.Introspector(
            conn=self.conn,
            cur=self.cur,
            schema=schema,
        )
        self.command = _commands.Command(
            conn=self.conn,
            cur=self.cur,
            introspector=self.introspector,
            schema=schema,
            partition_config=partition_config,
        )

        self.table = table
        self.schema = schema
        self._check_table_exists()

        # Cache the pk_column early to avoid issues when the table is
        # partitioned later (which creates a composite PK). We do this
        # after checking the table exists so we can safely introspect it.
        # The original table always has a single-column PK; partitioning
        # only affects the copy table until swap() is called.
        self.pk_column = ""
        pk_info = self.introspector.get_primary_key_info(table=self.table)
        if pk_info and len(pk_info.columns) == 1:
            self.pk_column = pk_info.columns[0]

        if not skip_permissions_check:
            self._check_user_permissions()

        self.batch_size = batch_size
        self.post_backfill_batch_callback = post_backfill_batch_callback
        self.lock_timeout = lock_timeout
        self.convert_pk_to_bigint = convert_pk_to_bigint
        self.columns_to_convert_to_bigint = list(
            dict.fromkeys(columns_to_convert_to_bigint)
        )
        self.allow_empty = allow_empty
        self.sync_strategy = sync_strategy
        self.partition_config = partition_config

        # Names for psycopack objects are stored in the Registry
        self.registry = _registry.Registry(
            conn=self.conn,
            cur=self.cur,
            schema=schema,
            introspector=self.introspector,
            command=self.command,
            table=table,
            sync_strategy=sync_strategy,
        )
        registry_row = self.registry.get_registry_row()
        self.copy_table = registry_row.copy_table
        self.id_seq = registry_row.id_seq
        self.function = registry_row.function
        self.trigger = registry_row.trigger
        self.backfill_log = registry_row.backfill_log
        # Names after the original table once it has been swapped.
        self.repacked_name = registry_row.repacked_name
        self.repacked_function = registry_row.repacked_function
        self.repacked_trigger = registry_row.repacked_trigger
        # Names specific to the CHANGE_LOG strategy
        self.change_log = registry_row.change_log
        self.change_log_trigger = registry_row.change_log_trigger
        self.change_log_function = registry_row.change_log_function
        self.change_log_copy_function = registry_row.change_log_copy_function
        self.change_log_batch_size = change_log_batch_size

        self.tracker = _tracker.Tracker(
            table=self.table,
            conn=self.conn,
            cur=self.cur,
            copy_table=self.copy_table,
            trigger=self.trigger,
            backfill_log=self.backfill_log,
            repacked_name=self.repacked_name,
            repacked_trigger=self.repacked_trigger,
            change_log=self.change_log,
            change_log_trigger=self.change_log_trigger,
            sync_strategy=self.sync_strategy,
            introspector=self.introspector,
            command=self.command,
            schema=schema,
        )

    @property
    def _converts_pk(self) -> bool:
        return (
            self.convert_pk_to_bigint
            or self.pk_column in self.columns_to_convert_to_bigint
        )

    @property
    def _all_columns_to_convert_to_bigint(self) -> list[str]:
        """
        All the columns to convert to bigint, including the primary key when
        the (to be deprecated) convert_pk_to_bigint option is set.
        """
        columns = list(self.columns_to_convert_to_bigint)
        if self.convert_pk_to_bigint and self.pk_column not in columns:
            columns.insert(0, self.pk_column)
        return columns

    def full(self) -> None:
        """
        Process a full table repack from beginning to end.
        """
        stage = self.tracker.get_current_stage()
        if stage == _tracker.Stage.PRE_VALIDATION:
            self.pre_validate()
            self.setup_repacking()
            self.backfill()
            self.sync_schemas()
            self.post_sync_update()
            self.swap()
            self.clean_up()

        if stage == _tracker.Stage.SETUP:
            self.setup_repacking()
            self.backfill()
            self.sync_schemas()
            self.post_sync_update()
            self.swap()
            self.clean_up()

        if stage == _tracker.Stage.BACKFILL:
            self.backfill()
            self.sync_schemas()
            self.post_sync_update()
            self.swap()
            self.clean_up()

        if stage == _tracker.Stage.SYNC_SCHEMAS:
            self.sync_schemas()
            self.post_sync_update()
            self.swap()
            self.clean_up()

        if stage == _tracker.Stage.POST_SYNC_UPDATE:
            self.post_sync_update()
            self.swap()
            self.clean_up()

        if stage == _tracker.Stage.SWAP:
            self.swap()
            self.clean_up()

        if stage == _tracker.Stage.CLEAN_UP:
            self.clean_up()

    def pre_validate(self) -> None:
        with self.tracker.track(_tracker.Stage.PRE_VALIDATION):
            if not self.allow_empty and self.introspector.table_is_empty(
                table=self.table
            ):
                raise TableIsEmpty("No reason to repack an empty table.")

            if self.introspector.is_inherited_table(table=self.table):
                raise InheritedTable("Psycopack does not support inherited tables.")

            pk_info = self.introspector.get_primary_key_info(table=self.table)

            if not pk_info:
                raise PrimaryKeyNotFound(
                    "Psycopack does not support tables without a primary key."
                )
            if len(pk_info.columns) > 1:
                raise CompositePrimaryKey(
                    "Psycopack does not support tables with composite primary keys."
                )
            supported_pk_data_types = (
                "bigint",
                "bigserial",
                "integer",
                "serial",
                "smallint",
                "smallserial",
            )
            pk_column = pk_info.columns[0]
            pk_data_type = pk_info.data_types[0]
            if pk_data_type not in supported_pk_data_types:
                raise UnsupportedPrimaryKey(
                    f"Psycopack only supports primary key columns called 'id' "
                    f"that are in the supported types: {supported_pk_data_types}. "
                    f"Found a column named: '{pk_column}' of type "
                    f"'{pk_data_type}' instead."
                )

            unsupported_triggers = [
                trigger
                for trigger in self.introspector.get_triggers(table=self.table)
                # Filter out any internal triggers that Postgres creates;
                # usually to enforce constraints, and also filter out the
                # triggers created by psycopack, as we can handle them
                # idempotently. If such triggers are present here the user
                # might have come from an interrupted/erroneous table
                # repacking.
                if (not trigger.is_internal and not trigger.is_psycopack_trigger)
            ]
            if any(unsupported_triggers):
                raise TableHasTriggers(
                    "Psycopack does not support table with triggers."
                )

            # The (to be deprecated) convert_pk_to_bigint option is strict,
            # whereas columns listed in columns_to_convert_to_bigint that are already
            # bigint are skipped.
            if self.convert_pk_to_bigint and "big" in pk_data_type:
                raise InvalidPrimaryKeyTypeForConversion(
                    f"Psycopack can't convert the table's primary key type "
                    f"from {pk_data_type} to a larger type."
                )

            for column in self.columns_to_convert_to_bigint:
                column_data_type = self.introspector.get_column_data_type(
                    table=self.table, column=column
                )
                if column_data_type is None:
                    raise ColumnDoesNotExist(
                        f"Can't convert column '{column}' to bigint, as it "
                        f"does not exist in the table {self.table}."
                    )
                if column_data_type not in ("integer", "smallint", "bigint"):
                    raise InvalidColumnTypeForConversion(
                        f"Psycopack can't convert column '{column}' from "
                        f"{column_data_type} to bigint. Only integer, smallint "
                        f"and bigint (no-op) columns can be converted."
                    )

            invalid_indexes: list[str] = [
                i.name
                for i in self.introspector.get_index_def(table=self.table)
                if i.is_valid is False
            ]
            if invalid_indexes:
                raise InvalidIndexes(
                    f"Please either DROP or REINDEX the following indexes "
                    f"before proceeding with Psycopack: {invalid_indexes}."
                )

            fks_in_different_schema = [
                f"{fk.schema}.{fk.name}"
                for fk in self.introspector.get_referring_fks(table=self.table)
                if fk.schema != self.schema
            ]
            if len(fks_in_different_schema) > 0:
                raise ReferringForeignKeyInDifferentSchema(
                    f"Psycopack does not yet support tables with referring "
                    f"foreign keys in another schema. The table {self.table} "
                    f"has the following referring foreign keys in a different "
                    f"schema: {fks_in_different_schema}."
                )

            deferrable_unique_constraints = [
                c.name
                for c in self.introspector.get_constraints(
                    table=self.table, types=["u"]
                )
                if c.is_deferrable
            ]
            if deferrable_unique_constraints:
                raise DeferrableUniqueConstraint(
                    f"Psycopack does not currently support tables with "
                    f"deferrable unique constraints. The table {self.table} "
                    f"has the following deferrable unique constraints: "
                    f"{deferrable_unique_constraints}."
                )

            if self.partition_config:
                referring_fks = self.introspector.get_referring_fks(table=self.table)
                if referring_fks:
                    fk_names = [
                        f"{fk.schema}.{fk.referring_table}.{fk.name}"
                        for fk in referring_fks
                    ]
                    raise PartitioningForTableWithReferringFKs(
                        f"Psycopack does not support partitioning tables with "
                        f"referring foreign keys. The table {self.table} has "
                        f"the following referring foreign keys: {fk_names}."
                    )

    def setup_repacking(self) -> None:
        with (
            self.tracker.track(_tracker.Stage.SETUP),
            self.command.lock_timeout(self.lock_timeout),
        ):
            self._create_copy_table()
            self._create_copy_function()
            self._create_backfill_log()
            self._populate_backfill_log()

            if self.sync_strategy == _sync_strategy.SyncStrategy.CHANGE_LOG:
                self._create_change_log()
                self._create_change_log_function()
                self._create_change_log_trigger()
                self._create_change_log_copy_function()
            elif self.sync_strategy == _sync_strategy.SyncStrategy.DIRECT_TRIGGER:
                self._create_source_to_copy_table_trigger()

    def backfill(self) -> None:
        with self.tracker.track(_tracker.Stage.BACKFILL):
            self._perform_backfill()

    def sync_schemas(self) -> None:
        with self.tracker.track(_tracker.Stage.SYNC_SCHEMAS):
            # Partitioned tables don't support CONCURRENTLY for index creation
            concurrently = (
                self.sync_strategy != _sync_strategy.SyncStrategy.CHANGE_LOG
            ) and not self.partition_config
            self._create_indexes(concurrently=concurrently)
            with self.command.lock_timeout(self.lock_timeout):
                self._create_unique_constraints()
                self._create_check_and_fk_constraints()
                self._create_referring_fks()
                self.command.analyze(table=self.table)

                if self.sync_strategy == _sync_strategy.SyncStrategy.CHANGE_LOG:
                    # Schema is synced. Rely on the src-to-copy trigger from
                    # now on and remove the change log trigger to avoid making
                    # the change log grow indefinetely.
                    with self.command.db_transaction():
                        self.command.acquire_access_exclusive_lock(table=self.table)
                        self.command.acquire_access_exclusive_lock(
                            table=self.copy_table
                        )
                        assert self.change_log is not None
                        self.command.acquire_access_exclusive_lock(
                            table=self.change_log
                        )
                        self._create_source_to_copy_table_trigger()
                        assert self.change_log_trigger is not None
                        self.command.drop_trigger_if_exists(
                            table=self.table, trigger=self.change_log_trigger
                        )
                        assert self.change_log_function is not None
                        self.command.drop_function_if_exists(
                            function=self.change_log_function
                        )

    def post_sync_update(self) -> None:
        with self.tracker.track(_tracker.Stage.POST_SYNC_UPDATE):
            if self.sync_strategy == _sync_strategy.SyncStrategy.DIRECT_TRIGGER:
                return
            elif self.sync_strategy == _sync_strategy.SyncStrategy.CHANGE_LOG:
                return self._post_sync_update_for_change_log()
            else:  # pragma: no cover
                raise NotImplementedError

    def _post_sync_update_for_change_log(self) -> None:
        assert self.change_log is not None
        assert self.change_log_batch_size is not None
        assert self.change_log_copy_function is not None

        while True:
            with self.command.db_transaction():
                change_log_batch = self.introspector.get_change_log_batch(
                    table=self.change_log,
                    batch_size=self.change_log_batch_size,
                )
                if not change_log_batch:
                    # No batches available to process at present.
                    break

                self.command.execute_change_log_copy_function(
                    function=self.change_log_copy_function,
                    batch_size=self.change_log_batch_size,
                )

    def swap(self) -> None:
        """
        1. Drop the trigger (and function) that kept the copy table in sync.
        2. Swap the primary key sequence names.
        3. Rename the copy table (new) to the original name and the original
           (old) table to a new temp name.
        4. Create triggers from the new table to the old table to keep
           both in sync, in case the changes need to be reverted.
        """
        with self.tracker.track(_tracker.Stage.SWAP):
            with (
                self.command.db_transaction(),
                self.command.lock_timeout(self.lock_timeout),
            ):
                self.command.acquire_access_exclusive_lock(table=self.table)
                self.command.acquire_access_exclusive_lock(table=self.copy_table)
                self.command.drop_trigger_if_exists(
                    table=self.table, trigger=self.trigger
                )
                self.command.drop_function_if_exists(function=self.function)
                if self.introspector.get_pk_sequence_name(
                    table=self.table
                ) and self.introspector.get_pk_sequence_name(table=self.copy_table):
                    self.command.swap_pk_sequence_name(
                        first_table=self.table, second_table=self.copy_table
                    )
                    self.command.transfer_pk_sequence_value(
                        source_table=self.table,
                        dest_table=self.copy_table,
                    )
                self.command.rename_table(
                    table_from=self.table, table_to=self.repacked_name
                )
                self.command.rename_table(
                    table_from=self.copy_table, table_to=self.table
                )
                self.command.create_copy_function(
                    function=self.repacked_function,
                    table_from=self.table,
                    table_to=self.repacked_name,
                    columns=self.introspector.get_table_columns(table=self.table),
                    pk_column=self.pk_column,
                )
                self.command.drop_trigger_if_exists(
                    table=self.table, trigger=self.repacked_trigger
                )
                self.command.create_source_to_copy_trigger(
                    trigger_name=self.repacked_trigger,
                    function=self.repacked_function,
                    table_from=self.table,
                    table_to=self.repacked_name,
                    pk_column=self.pk_column,
                )

    def revert_swap(self) -> None:
        """
        After calling swap(), this function can be called if any issues come up
        to revert back to using the original table instead of the repacked one.

        1. Drop the trigger (and function) that kept the original table in sync
           with the swapped-in copy.
        2. Swap the primary key sequence names.
        3. Rename the copy table back to its original copy name, and the
           original table back to its original name.
        4. Create triggers from the old table to the copy table to keep both in
           sync.
        """
        with (
            self.command.db_transaction(),
            self.command.lock_timeout(self.lock_timeout),
        ):
            self.tracker._revert_swap()
            self.command.acquire_access_exclusive_lock(table=self.table)
            self.command.acquire_access_exclusive_lock(table=self.repacked_name)
            self.command.drop_trigger_if_exists(
                table=self.table,
                trigger=self.repacked_trigger,
            )
            self.command.drop_function_if_exists(function=self.repacked_function)
            if self.introspector.get_pk_sequence_name(
                table=self.table
            ) and self.introspector.get_pk_sequence_name(table=self.repacked_name):
                self.command.swap_pk_sequence_name(
                    first_table=self.table, second_table=self.repacked_name
                )
                self.command.transfer_pk_sequence_value(
                    source_table=self.table,
                    dest_table=self.repacked_name,
                )

            self.command.rename_table(table_from=self.table, table_to=self.copy_table)
            self.command.rename_table(
                table_from=self.repacked_name, table_to=self.table
            )
            self._create_copy_function()
            self._create_source_to_copy_table_trigger()

    def clean_up(self) -> None:
        with self.tracker.track(_tracker.Stage.CLEAN_UP):
            # Rename indexes using a dict data structure to hold names from/to.
            # Also deal with duplicated indexes in the same column.
            indexes: dict[str, list[dict[str, str]]] = defaultdict(list)
            for idx in self.introspector.get_index_def(table=self.repacked_name):
                sql = idx.definition
                sql_arr = sql.split(" ON")
                sql = sql_arr[1].replace(self.repacked_name, self.table)
                indexes[sql].append({"idx_from": idx.name})

            for idx in self.introspector.get_index_def(table=self.table):
                sql = idx.definition
                sql_arr = sql.split(" ON")
                sql = sql_arr[1]
                # Find matching index. Skip if not found (e.g., partitioned table with different PK)
                matching_idx = next(
                    (idx for idx in indexes.get(sql, []) if "idx_to" not in idx),
                    None,
                )
                if matching_idx:
                    matching_idx["idx_to"] = idx.name

            # Rename foreign keys from other tables using a dict data structure to
            # hold names from/to. Support multiple FKs from the same referring table.
            # Match FKs by their definition (columns), similar to how indexes are matched.
            fk_definitions: dict[str, list[dict[str, str]]] = defaultdict(list)

            for fk in self.introspector.get_referring_fks(table=self.repacked_name):
                # Normalize the FK definition by replacing the old table name with the new one
                # This allows us to match FKs based on their structure.
                fk_def = fk.definition.replace(
                    f"REFERENCES {self.schema}.{self.repacked_name}",
                    f"REFERENCES {self.schema}.{self.table}",
                ).replace(
                    f"REFERENCES {self.repacked_name}",
                    f"REFERENCES {self.table}",
                )
                fk_definitions[fk_def].append(
                    {
                        "cons_from": fk.name,
                        "referring_table": fk.referring_table,
                    }
                )

            for fk in self.introspector.get_referring_fks(table=self.table):
                # Use the FK definition as the key to match with the old FK.
                fk_def = fk.definition
                if fk_def in fk_definitions:
                    # Find the first unmatched FK with this definition.
                    fk_pair = next(
                        (
                            pair
                            for pair in fk_definitions[fk_def]
                            if "cons_to" not in pair
                        ),
                    )
                    if fk_pair:
                        fk_pair["cons_to"] = fk.name

            with (
                self.command.db_transaction(),
                self.command.lock_timeout(self.lock_timeout),
            ):
                self.command.drop_trigger_if_exists(
                    table=self.table, trigger=self.repacked_trigger
                )
                self.command.drop_function_if_exists(function=self.repacked_function)

                old_pk_info = self.introspector.get_primary_key_info(
                    table=self.repacked_name
                )
                pk_was_converted = (
                    self._converts_pk
                    and old_pk_info is not None
                    and "big" not in old_pk_info.data_types[0]
                )
                if pk_was_converted and self.introspector.get_pk_sequence_name(
                    table=self.table
                ):
                    self.command.update_pk_sequence_value(table=self.table)

                for idx_sql in indexes:
                    for index_data in indexes[idx_sql]:
                        # Skip if no matching index was found (e.g., partitioned table with different PK)
                        if "idx_to" not in index_data:
                            continue
                        self.command.rename_index(
                            idx_from=index_data["idx_from"],
                            idx_to=_identifiers.build_postgres_identifier(
                                [index_data["idx_from"]], "idx_from"
                            ),
                        )
                        self.command.rename_index(
                            idx_from=index_data["idx_to"],
                            idx_to=index_data["idx_from"],
                        )

                for fk_def in fk_definitions:
                    for fk_data in fk_definitions[fk_def]:
                        # Skip if no matching FK was found (e.g., partitioned table)
                        if "cons_to" not in fk_data:
                            continue
                        self.command.drop_constraint(
                            table=fk_data["referring_table"],
                            constraint=fk_data["cons_from"],
                        )
                        self.command.rename_constraint(
                            table=fk_data["referring_table"],
                            cons_from=fk_data["cons_to"],
                            cons_to=fk_data["cons_from"],
                        )

                # For partitioned tables, drop referring FKs before dropping the table
                if self.partition_config:
                    for fk in self.introspector.get_referring_fks(
                        table=self.repacked_name
                    ):
                        self.command.drop_constraint(
                            table=fk.referring_table, constraint=fk.name
                        )

                self.command.drop_table_if_exists(table=self.repacked_name)
                self.command.drop_table_if_exists(table=self.backfill_log)
                self.registry.delete_row_for(table=self.table)

                if self.sync_strategy == _sync_strategy.SyncStrategy.CHANGE_LOG:
                    # The change log trigger and function have already been
                    # dropped during the schema sync stage. The table is the
                    # only artefact remaining.
                    assert self.change_log is not None
                    self.command.drop_table_if_exists(table=self.change_log)

    def reset(self) -> None:
        current_stage = self.tracker.get_current_stage()
        if current_stage == _tracker.Stage.PRE_VALIDATION:
            raise InvalidStageForReset(
                "Psycopack hasn't run yet. There is no need to call reset."
            )
        if current_stage == _tracker.Stage.CLEAN_UP:
            raise InvalidStageForReset(
                f"Psycopack cannot reset from the CLEAN_UP stage. At this "
                f"point the table {self.table} has already been swapped and "
                f"cannot be reset. Try performing a revert_swap before trying "
                f"to reset the whole psycopack process."
            )

        with self.command.db_transaction():
            if self.introspector.get_table_oid(table=self.copy_table):
                fks = self.introspector.get_referring_fks(table=self.copy_table)
                for fk in fks:
                    self.command.drop_constraint(
                        table=fk.referring_table, constraint=fk.name
                    )
            self.command.drop_trigger_if_exists(table=self.table, trigger=self.trigger)
            self.command.drop_function_if_exists(function=self.function)
            self.command.drop_table_if_exists(table=self.backfill_log)
            self.command.drop_table_if_exists(table=self.copy_table)
            self.command.drop_sequence_if_exists(seq=self.id_seq)
            self.command.drop_table_if_exists(table=self.tracker.tracker_table)

            if self.sync_strategy == _sync_strategy.SyncStrategy.CHANGE_LOG:
                # Drop all remaining artefacts associated with the change log
                # table.
                assert self.change_log is not None
                assert self.change_log_trigger is not None
                assert self.change_log_function is not None
                assert self.change_log_copy_function is not None
                self.command.drop_table_if_exists(table=self.change_log)
                self.command.drop_trigger_if_exists(
                    table=self.table, trigger=self.change_log_trigger
                )
                self.command.drop_function_if_exists(function=self.change_log_function)
                self.command.drop_function_if_exists(
                    function=self.change_log_copy_function
                )

    def _create_copy_table(self) -> None:
        # Checks if other relating objects have FKs pointing to the copy table
        # first. Deletes them (if any) as they might have been created by a
        # failed previous repacking process.
        if self.introspector.get_table_oid(table=self.copy_table) is not None:
            for fk in self.introspector.get_referring_fks(table=self.copy_table):
                self.command.drop_constraint(
                    table=fk.referring_table, constraint=fk.name
                )
            self.command.drop_table_if_exists(table=self.copy_table)

        self.command.create_copy_table(
            base_table=self.table, copy_table=self.copy_table
        )

        # The PK (and the implicit index created from it) are necessary for the
        # triggers to perform index lookups when writing to the table.
        self.command.add_pk(table=self.copy_table, pk_column=self.pk_column)

        for column in self._all_columns_to_convert_to_bigint:
            if (
                self.introspector.get_column_data_type(table=self.table, column=column)
                == "bigint"
            ):
                # Already bigint, nothing to convert.
                continue
            self.command.convert_column_to_bigint(
                table=self.copy_table,
                column=column,
            )

        pk_info = self.introspector.get_primary_key_info(table=self.table)
        assert pk_info is not None and len(pk_info.columns) == 1

        if pk_info.identity_type:
            self.command.set_generated_identity(
                table=self.copy_table,
                always=(pk_info.identity_type == "a"),
                pk_column=self.pk_column,
            )
        elif seq := self.introspector.get_pk_sequence_name(table=self.table):
            # Create a new sequence for the copied table's id column so that it
            # does not depend on the original's one. Otherwise, we wouldn't be
            # able to delete the original table after the repack process is
            # completed as it would have a dependency (the copy's table seq).
            self.command.drop_sequence_if_exists(seq=self.id_seq)
            self.command.create_sequence(
                seq=self.id_seq,
                bigint=("big" in pk_info.data_types[0].lower()),
                minvalue=self.introspector.get_pk_sequence_min_value(seq=seq),
            )
            self.command.set_table_id_seq(
                table=self.copy_table,
                seq=self.id_seq,
                pk_column=self.pk_column,
            )

        # If the original table has exclusion constraints, they need to be
        # replicated here when setting up the copy table. This is a limitation
        # from Postgres, as there is no way to create an exclusion constraint
        # ONLINE later when syncing the copy schema with the original table.
        exclusion_constraints = self.introspector.get_constraints(
            table=self.table,
            types=["x"],
        )
        for constraint in exclusion_constraints:
            self.command.create_constraint(
                table=self.copy_table,
                # Exclusion constraints are backed up by indexes, and because
                # indexes must have unique names, we need to name the exclusion
                # constraint with a temporary name here.
                name=_identifiers.build_postgres_identifier(
                    [constraint.name], "psycopack"
                ),
                definition=constraint.definition,
            )

    def _create_copy_function(self) -> None:
        self.command.drop_function_if_exists(function=self.function)
        self.command.create_copy_function(
            function=self.function,
            table_from=self.table,
            table_to=self.copy_table,
            columns=self.introspector.get_table_columns(table=self.table),
            pk_column=self.pk_column,
        )

    def _create_source_to_copy_table_trigger(self) -> None:
        self.command.drop_trigger_if_exists(table=self.table, trigger=self.trigger)
        self.command.create_source_to_copy_trigger(
            trigger_name=self.trigger,
            function=self.function,
            table_from=self.table,
            table_to=self.copy_table,
            pk_column=self.pk_column,
        )

    def _create_backfill_log(self) -> None:
        self.command.drop_table_if_exists(table=self.backfill_log)
        self.command.create_backfill_log(table=self.backfill_log)

    def _create_change_log(self) -> None:
        assert self.change_log is not None
        self.command.drop_table_if_exists(table=self.change_log)
        self.command.create_change_log(src_table=self.table, change_log=self.change_log)

    def _create_change_log_function(self) -> None:
        assert self.change_log_function is not None
        assert self.change_log is not None

        self.command.drop_function_if_exists(function=self.change_log_function)
        self.command.create_change_log_function(
            function=self.change_log_function,
            table_from=self.table,
            table_to=self.change_log,
        )

    def _create_change_log_copy_function(self) -> None:
        assert self.change_log_copy_function is not None
        assert self.change_log is not None

        self.command.drop_function_if_exists(function=self.change_log_copy_function)
        self.command.create_change_log_copy_function(
            function=self.change_log_copy_function,
            table_from=self.table,
            table_to=self.copy_table,
            pk_column=self.pk_column,
            change_log=self.change_log,
            columns=self.introspector.get_table_columns(table=self.table),
        )

    def _create_change_log_trigger(self) -> None:
        assert self.change_log_trigger is not None
        assert self.change_log_function is not None

        self.command.drop_trigger_if_exists(
            table=self.table, trigger=self.change_log_trigger
        )
        self.command.create_change_log_trigger(
            trigger_name=self.change_log_trigger,
            function=self.change_log_function,
            table_from=self.table,
            table_to=self.copy_table,
            pk_column=self.pk_column,
        )

    def _populate_backfill_log(self) -> None:
        # positive pk values
        min_and_max = self.introspector.get_min_and_max_pk(
            table=self.table,
            pk_column=self.pk_column,
            positive=True,
        )
        if min_and_max is not None:
            min_pk, max_pk = min_and_max
            self.command.populate_backfill_log(
                table=self.backfill_log,
                batch_size=self.batch_size,
                min_pk=min_pk,
                max_pk=max_pk,
            )

        # negative pk values
        min_and_max = self.introspector.get_min_and_max_pk(
            table=self.table,
            pk_column=self.pk_column,
            positive=False,
        )
        if min_and_max is not None:
            min_pk, max_pk = min_and_max
            self.command.populate_backfill_log(
                table=self.backfill_log,
                batch_size=self.batch_size,
                min_pk=min_pk,
                max_pk=max_pk,
            )

    def _perform_backfill(self) -> None:
        # TODO: This can be distributed across many workers instead of being
        # an infinite single-threaded loop.
        while True:
            with self.command.db_transaction():
                batch = self.introspector.get_backfill_batch(table=self.backfill_log)
                if not batch:
                    # No batches available to process at present.
                    break
                self.command.execute_copy_function(function=self.function, batch=batch)
                self.command.set_batch_to_finished(table=self.backfill_log, batch=batch)

            if self.post_backfill_batch_callback:
                self.post_backfill_batch_callback(batch)

    def _create_indexes(self, concurrently: bool) -> None:
        # Start by checking if there are any invalid indexes already created
        # due to a previous Psycopack run that failed midway through and delete
        # them. This excludes the primary index and exclusion constraints which
        # have been dealt with before this step.
        invalid_indexes = [
            index
            for index in self.introspector.get_index_def(table=self.copy_table)
            if (not index.is_primary)
            and (not index.is_exclusion)
            and (not index.is_valid)
        ]
        if invalid_indexes:
            with self.command.lock_timeout(datetime.timedelta(seconds=0)):
                for index in invalid_indexes:
                    self.command.drop_index_concurrently_if_exists(index=index.name)

        # We already created a PK index when creating the copy table, so we'll
        # skip it here as it does not need to be recreated. The same is true
        # for indexes servicing an exclusion constraint.
        indexes = [
            index
            for index in self.introspector.get_index_def(table=self.table)
            if (not index.is_primary) and (not index.is_exclusion)
        ]
        with self.command.lock_timeout(datetime.timedelta(seconds=0)):
            for index in indexes:
                name = index.name
                sql = index.definition

                # For partitioned tables, convert UNIQUE indexes to regular indexes
                # since unique constraints must include all partitioning columns
                if self.partition_config and "UNIQUE" in sql:
                    sql = sql.replace("CREATE UNIQUE INDEX", "CREATE INDEX")

                if concurrently:
                    sql = sql.replace(
                        "CREATE INDEX", "CREATE INDEX CONCURRENTLY IF NOT EXISTS"
                    )
                else:
                    sql = sql.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS")

                if concurrently:
                    sql = sql.replace(
                        "CREATE UNIQUE INDEX",
                        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS",
                    )
                else:
                    sql = sql.replace(
                        "CREATE UNIQUE INDEX",
                        "CREATE UNIQUE INDEX IF NOT EXISTS",
                    )

                sql_arr = sql.split(" ON")
                new_name = _identifiers.build_postgres_identifier([name], "psycopack")
                sql_arr[0] = sql_arr[0].replace(name, new_name)

                # Split further to handle when the column name is the same or
                # contains the table name in it.
                sql_arr_tmp = sql_arr[1].split("USING ")
                sql_arr_tmp[0] = sql_arr_tmp[0].replace(self.table, self.copy_table)
                sql_arr[1] = "USING ".join(sql_arr_tmp)

                sql = " ON ".join(sql_arr)
                self.cur.execute(sql)

    def _create_unique_constraints(self) -> None:
        # Skip unique constraints for partitioned tables since they must
        # include all partitioning columns
        if self.partition_config:
            return

        table_constraints = self.introspector.get_constraints(
            table=self.table, types=["u"]
        )
        copy_constraints = self.introspector.get_constraints(
            table=self.copy_table, types=["u"]
        )
        for cons in table_constraints:
            constraint_name = _identifiers.build_postgres_identifier(
                [cons.name], "psycopack"
            )
            if any(c.name == constraint_name for c in copy_constraints):
                # This constraint has already been created by a previous run.
                continue
            if not cons.is_validated:  # pragma: no cover
                # TODO: Gotta handle that case later
                continue
            self.command.create_unique_constraint_using_idx(
                table=self.copy_table,
                constraint=constraint_name,
                # From previous steps, the index name is the same as the
                # constraint, not a typo!
                index=constraint_name,
            )

    def _create_check_and_fk_constraints(self) -> None:
        table_constraints = self.introspector.get_constraints(
            table=self.table, types=["c", "f"]
        )
        copy_constraints = self.introspector.get_constraints(
            table=self.copy_table, types=["c", "f"]
        )
        for cons in table_constraints:
            existing_cons = next(
                (c for c in copy_constraints if c.name == cons.name), None
            )
            if existing_cons and existing_cons.is_validated == cons.is_validated:
                # This constraint has already been created by a previous run
                # and exactly matches the constraint validation level from the
                # original table.
                continue
            if not existing_cons:
                self.command.create_not_valid_constraint_from_def(
                    table=self.copy_table,
                    constraint=cons.name,
                    definition=cons.definition,
                    is_validated=cons.is_validated,
                )
            if cons.is_validated:
                self.command.validate_constraint(
                    table=self.copy_table, constraint=cons.name
                )

    def _create_referring_fks(self) -> None:
        # Skip referring FKs for partitioned tables since the PK now includes
        # the partition column, making it incompatible with existing FKs
        if self.partition_config:
            return

        table_fks = self.introspector.get_referring_fks(table=self.table)
        copy_fks = self.introspector.get_referring_fks(table=self.copy_table)

        for fk in table_fks:
            constraint_name = _identifiers.build_postgres_identifier(
                [fk.name], "psycopack"
            )
            existing_fk = next((f for f in copy_fks if f.name == constraint_name), None)
            if existing_fk and existing_fk.is_validated == fk.is_validated:
                # This constraint has already been created by a previous run
                # and exactly matches the constraint validation level from the
                # original table.
                continue
            if not existing_fk:
                if f"{self.schema}.{self.table}" in fk.definition:
                    definition = fk.definition.replace(
                        f"REFERENCES {self.schema}.{self.table}",
                        f"REFERENCES {self.schema}.{self.copy_table}",
                    )
                else:
                    definition = fk.definition.replace(
                        f"REFERENCES {self.table}",
                        f"REFERENCES {self.copy_table}",
                    )
                self.command.create_not_valid_constraint_from_def(
                    table=fk.referring_table,
                    constraint=constraint_name,
                    definition=definition,
                    is_validated=fk.is_validated,
                )
            if fk.is_validated:
                self.command.validate_constraint(
                    table=fk.referring_table, constraint=constraint_name
                )

    def _check_user_permissions(self) -> None:
        if not self.introspector.has_create_and_usage_privilege_on_schema():
            user = self.introspector.get_user()
            raise NoCreateAndUsagePrivilegeOnSchema(
                f"Psycopack requires the database user to have CREATE and USAGE "
                f"privilege on the {self.schema} schema to create auxiliary "
                f"objects. You can grant it to your user via:\n"
                f"GRANT CREATE, USAGE ON SCHEMA {self.schema} TO {user};"
            )

        if not self.introspector.is_table_owner(table=self.table, schema=self.schema):
            user = self.introspector.get_user()
            raise NotTableOwner(
                f"Psycopack requires the database user to have ownership of "
                f"the table {self.schema}.{self.table}. You can grant it to "
                f"your user via:\n"
                f"ALTER TABLE {self.schema}.{self.table} OWNER TO {user};"
            )

        referring_tables_without_ownership = [
            f"{fk.schema}.{fk.referring_table}"
            for fk in self.introspector.get_referring_fks(table=self.table)
            if not fk.is_owned_by_user
        ]
        if referring_tables_without_ownership:
            user = self.introspector.get_user()
            message = (
                f"Psycopack requires the user to have ownership of tables that "
                f"have foreign keys pointing to the table {self.schema}.{self.table}. "
                f"You can grant ownership to your user via the following commands:\n"
            )
            for table in referring_tables_without_ownership:
                message += f"ALTER TABLE {table} OWNER TO {user};\n"
            raise NoReferringTableOwnership(message)

        referred_fks_without_references_privilege = [
            fk
            for fk in self.introspector.get_referred_fks(
                table=self.table, schema=self.schema
            )
            if "REFERENCES" not in fk.privileges
        ]
        if referred_fks_without_references_privilege:
            user = self.introspector.get_user()
            tables_missing_ownership = [
                f"{fk.schema}.{fk.name}"
                for fk in referred_fks_without_references_privilege
            ]
            message = (
                f"Psycopack requires the user to REFERENCES privilege on tables that "
                f"{self.schema}.{self.table} has foreign keys to. "
                f"You can grant this privilege to your user via the following commands:\n"
            )
            for table in tables_missing_ownership:
                message += f"GRANT REFERENCES ON TABLE {table} TO {user};\n"
            raise NoReferencesPrivilege(message)

    def _check_table_exists(self) -> None:
        oid = self.introspector.get_table_oid(table=self.table)
        if oid is None:
            raise TableDoesNotExist(
                f'Table "{self.schema}.{self.table}" does not exist.'
            )
