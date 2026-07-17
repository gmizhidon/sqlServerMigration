using sqlServerMigration;

string source =
    "Server=SERVER_NAME;Database=DATABASE_NAME;User Id=USER_ID;Password=PASSWORD;Integrated Security=False;TrustServerCertificate=True;Encrypt=False";

string destination =
    "Server=SERVER_NAME;Database=DATABASE_NAME;User Id=USER_ID;Password=PASSWORD;Integrated Security=False;TrustServerCertificate=True;Encrypt=False";

var engine = new BulkCopyEngine(
    source: source,
    destination: destination,
    batchSize: 50000,
    notifyAfter: 50000,
    timeout: 0,
    workerCount: 4,
    logFile: "BulkCopy.log");

await engine.CopyDatabase();

Console.WriteLine("Finished");