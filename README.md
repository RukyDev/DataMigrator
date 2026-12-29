# DataMigrator (.NET 8)

A focused console utility that copies selected tables from one SQL Server database to another, creating destination tables when they do not exist.

## What it does

- Reads a configured list of tables from a source SQL Server database
- Infers a destination table definition from the source schema
- Creates the destination table if it is missing
- Inserts rows using parameterised values
- Migrates tables in parallel

Current table list is defined in `DataMigrator/Program.cs` (`cust`, `DimAccount`, `DimCurrency`). Edit that list for your own migration.

## Prerequisites

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8)
- Source and destination SQL Server databases you are authorised to read from and write to
- A backup of the destination database before any real run

## Configuration

No connection strings are committed to this repository. Supply them through environment variables or .NET user-secrets. See `DataMigrator/appsettings.example.json` for the shape.

| Key | Required | Purpose |
|-----|----------|---------|
| `ConnectionStrings:SourceDB` | Yes | Source SQL Server connection string |
| `ConnectionStrings:DestinationDB` | Yes | Destination SQL Server connection string |

Example using environment variables (PowerShell):

```powershell
$env:ConnectionStrings__SourceDB = "Server=localhost;Database=SourceDb;Trusted_Connection=True;TrustServerCertificate=True"
$env:ConnectionStrings__DestinationDB = "Server=localhost;Database=DestinationDb;Trusted_Connection=True;TrustServerCertificate=True"
```

Example using environment variables (bash):

```bash
export ConnectionStrings__SourceDB="Server=localhost;Database=SourceDb;Trusted_Connection=True;TrustServerCertificate=True"
export ConnectionStrings__DestinationDB="Server=localhost;Database=DestinationDb;Trusted_Connection=True;TrustServerCertificate=True"
```

## Run it

From the repository root:

```bash
dotnet run --project DataMigrator/DataMigrator.csproj
```

Test against non-production databases first and verify row counts in the destination afterwards.

## Safety notes and limitations

Read these before using it on anything that matters:

- **Not idempotent:** re-running can insert the same rows again. Clear or reconcile destination tables first if you need a repeatable run.
- **Loads whole tables into memory:** suitable for small to medium tables, not multi-gigabyte migrations. There is no streaming, batching, checkpoint or resume.
- **Schema inference is simple and can be lossy:** strings become `NVARCHAR(MAX)`, decimals become `DECIMAL(18,2)`, and keys, indexes, constraints, identity columns and relationships are not preserved.
- **Table names are hard-coded** in `Program.cs`. Only use table names you control; do not feed untrusted input into the table list.
- **No transaction strategy:** a failure part-way through can leave some tables copied and others not. Back up first and verify afterwards.
- Never commit real connection strings. If a credential was ever committed, rotate it; deleting the file does not remove it from Git history.

For production migrations, use this as a starting point only, or use a dedicated migration tool with batching, logging, retries and verification.
