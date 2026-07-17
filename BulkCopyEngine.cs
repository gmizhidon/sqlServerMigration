using Microsoft.Data.SqlClient;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Reflection.PortableExecutable;
using System.Text;
using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace sqlServerMigration
{
    internal class BulkCopyEngine
    {
        private readonly string _sourceConnection;
        private readonly string _destinationConnection;
        private readonly int _batchSize;
        private readonly int _notifyAfter;
        private readonly int _timeout;
        private readonly int _workerCount;

        private readonly Logger _logger;

        private int _completed = 0;
        private int _successful = 0;
        private int _failed = 0;
        private int _tablesCount = 0;
        private long _allRowsCount = 0;
        private long _rowsCount = 0;

        public BulkCopyEngine(
            string source,
            string destination,
            int batchSize,
            int notifyAfter,
            int timeout,
            int workerCount,
            string logFile)
        {
            _sourceConnection = source;
            _destinationConnection = destination;
            _batchSize = batchSize;
            _notifyAfter = notifyAfter;
            _timeout = timeout;
            _workerCount = workerCount;

            _logger = new Logger(logFile);
        }

        public async Task CopyDatabase()
        {
            using var source = new SqlConnection(_sourceConnection);
            using var destination = new SqlConnection(_destinationConnection);

            await source.OpenAsync();
            await destination.OpenAsync();

            var sw = Stopwatch.StartNew();

            try
            {
                _logger.Write("Switching database to SIMPLE...");
                await SetRecoveryModel(destination, "SIMPLE");

                var tables = await GetTables(source);
                _tablesCount = tables.Count;
                _logger.Write($"Tables found: {_tablesCount}");

                ConcurrentQueue<TableInfo> queue = new(tables);

                _allRowsCount = await GetAllRowsCount(source);

                List<Task> workers = new();

                for (int i = 0; i < _workerCount; i++)
                    workers.Add(Worker(queue));

                await Task.WhenAll(workers);
                _logger.Write("All workers finished");

                // лучше эти шаги сделать вручную после переноса
                //using (var cmd = new SqlCommand("CHECKPOINT;", destination))
                //{
                //    await cmd.ExecuteNonQueryAsync();
                //}

                //_logger.Write("Updating statistics...");

                //using (var cmd = new SqlCommand( "EXEC sp_updatestats;", destination))
                //{
                //    cmd.CommandTimeout = 0;

                //    await cmd.ExecuteNonQueryAsync();
                //}

                //_logger.Write($"Restoring Recovery Model to FULL");
                //await SetRecoveryModel(destination, "FULL");
                //_logger.Write("Recovery model restored.");
            } finally
            {
                //await SetRecoveryModel(destination, "FULL");
                sw.Stop();
                _logger.Write($"Total time={sw.Elapsed}");
            }
            
        }

        private async Task<List<TableInfo>> GetTables(SqlConnection connection)
        {
            List<TableInfo> tables = new();

            string sql = @"
                SELECT
                    s.name,
                    t.name,
                    ISNULL(SUM(ps.row_count),0) rowsCount
                FROM sys.tables t
                JOIN sys.schemas s
                ON s.schema_id=t.schema_id
                JOIN sys.dm_db_partition_stats ps
                ON ps.object_id=t.object_id
                WHERE ps.index_id IN (0,1)
                GROUP BY s.name,t.name
                ORDER BY rowsCount DESC;";

            using var cmd = new SqlCommand(sql, connection);

            using var reader = await cmd.ExecuteReaderAsync();

            while (await reader.ReadAsync())
            {
                tables.Add(new TableInfo
                {
                    Schema = reader.GetString(0),
                    Name = reader.GetString(1),
                    RowsCount = reader.GetInt64(2),
                });
            }

            return tables;
        }

        private async Task<long> GetAllRowsCount(SqlConnection connection)
        {
            const string sql = @"
                SELECT sum(t.rowsCount) FROM(
                    SELECT
                        s.name as sName,
                        t.name as tName,
                        ISNULL(SUM(ps.row_count), 0) rowsCount
                    FROM sys.tables t
                    JOIN sys.schemas s
                    ON s.schema_id = t.schema_id
                    JOIN sys.dm_db_partition_stats ps
                    ON ps.object_id = t.object_id
                    WHERE ps.index_id IN(0, 1)
                    GROUP BY s.name, t.name
                ) as t;";

            using var cmd = new SqlCommand(sql, connection);

            object result = (await cmd.ExecuteScalarAsync() as object)!;

            long count = Convert.ToInt64(result);
            return count;
        }

        private async Task Worker(ConcurrentQueue<TableInfo> queue)
        {
            using SqlConnection source = new(_sourceConnection);

            using SqlConnection destination = new(_destinationConnection);

            await source.OpenAsync();
            await destination.OpenAsync();

            while (queue.TryDequeue(out var table))
            {
                try
                {
                    await CopyTable(
                        source,
                        destination,
                        table.Schema,
                        table.Name);
                    Interlocked.Increment(ref _successful);
                }
                catch (Exception ex)
                {
                    _logger.Write($"{table.Name}: {ex.Message}");
                    Interlocked.Increment(ref _failed);
                }

                Interlocked.Increment(ref _completed);
            }

            _logger.Write("Worker finished");
        }

        private async Task CopyTable(
            SqlConnection source,
            SqlConnection destination,
            string schema,
            string table)
        {
            string sql = $"SELECT * FROM [{schema}].[{table}]";

            using var cmd = new SqlCommand(sql, source);

            cmd.CommandTimeout = 0;

            using var reader = await cmd.ExecuteReaderAsync();

            using var bulk = new SqlBulkCopy(
                destination,
                SqlBulkCopyOptions.TableLock | SqlBulkCopyOptions.KeepIdentity,
                null);

            bulk.DestinationTableName = $"[{schema}].[{table}]";

            bulk.BatchSize = _batchSize;
            bulk.NotifyAfter = _notifyAfter;
            bulk.BulkCopyTimeout = _timeout;

            long lastRowsCopied = 0;

            bulk.SqlRowsCopied += (_, e) =>
            {
                long delta = e.RowsCopied - lastRowsCopied;
                lastRowsCopied = e.RowsCopied;

                Interlocked.Add(ref _rowsCount, delta);
                _logger.Write($"[{_completed}/{_tablesCount}] {schema}.{_tablesCount}");
                _logger.Write($"[{_rowsCount}/{_allRowsCount}] total rows");
            };

            var sw = Stopwatch.StartNew();
            await bulk.WriteToServerAsync(reader);
            sw.Stop();

            _logger.Write($"{schema}.{table} OK. Time={sw.Elapsed}");
        }

        private async Task SetRecoveryModel(SqlConnection connection, string model)
        {
            string database = connection.Database;

            string sql = $"ALTER DATABASE [{database}] SET RECOVERY {model};";

            using var cmd = new SqlCommand(sql, connection);

            cmd.CommandTimeout = 0;

            await cmd.ExecuteNonQueryAsync();
        }

        private class TableInfo
        {
            public string Schema { get; set; } = "";
            public string Name { get; set; } = "";
            public long RowsCount { get; set; } = 0;
        }
    }
}
