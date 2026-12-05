using Marraia.EventSourcing.MySql.Schema;
using Marraia.EventSourcing.Relational.Schema;
using MySqlConnector;

namespace Marraia.EventSourcing.MySql.Tests.Schema;

[Collection(MySqlTestGroup.Name)]
public sealed class MySqlEventStoreSchemaTests(MySqlContainerFixture mysql)
{
    private static readonly string[] Tables = ["es_events", "es_schema_history", "es_settings", "es_streams"];

    [Fact]
    public void Scripts_estao_em_sequencia_e_o_script_gerado_registra_a_versao()
    {
        Assert.Equal(1, MySqlEventStoreSchema.Scripts[0].Version);
        var sql = MySqlEventStoreSchema.GenerateScript(0);
        Assert.Contains("CREATE TABLE IF NOT EXISTS es_events", sql, StringComparison.Ordinal);
        Assert.Contains($"VALUES ({MySqlEventStoreSchema.LatestVersion}, ", sql, StringComparison.Ordinal);
        Assert.Equal(string.Empty, MySqlEventStoreSchema.GenerateScript(MySqlEventStoreSchema.LatestVersion));
    }

    [Fact]
    public async Task Aplica_o_schema_em_banco_vazio_e_e_idempotente()
    {
        await using var conn = await mysql.CreateDatabaseAsync();

        Assert.Equal(0, await MySqlEventStoreSchema.GetAppliedVersionAsync(conn));
        await MySqlEventStoreSchema.ApplyAsync(conn);
        await MySqlEventStoreSchema.ApplyAsync(conn);   // segunda vez não faz nada

        Assert.Equal(MySqlEventStoreSchema.LatestVersion, await MySqlEventStoreSchema.GetAppliedVersionAsync(conn));
        Assert.Equal(Tables, await ListTablesAsync(conn));
        Assert.Equal((long)MySqlEventStoreSchema.LatestVersion, await ScalarAsync(conn, "SELECT COUNT(*) FROM es_schema_history"));
    }

    [Theory]
    [InlineData(SchemaParts.SameDatabase, "es_events,es_schema_history,es_settings,es_streams", "state,event-log")]
    [InlineData(SchemaParts.StateDatabase, "es_outbox,es_schema_history,es_settings,es_streams", "state,outbox")]
    [InlineData(SchemaParts.EventLogDatabase, "es_events,es_schema_history", "event-log")]
    public async Task Cada_banco_recebe_so_as_tabelas_do_seu_papel(SchemaParts parts, string tables, string recorded)
    {
        await using var conn = await mysql.CreateDatabaseAsync();
        await MySqlEventStoreSchema.ApplyAsync(conn, parts);

        Assert.Equal(tables, string.Join(',', await ListTablesAsync(conn)));
        Assert.Equal(recorded, await ScalarAsync(conn, "SELECT parts FROM es_schema_history"));
        Assert.Equal(new SchemaState(MySqlEventStoreSchema.LatestVersion, parts), await MySqlEventStoreSchema.GetStateAsync(conn));
    }

    [Fact]
    public async Task Parte_que_falta_e_acrescentada_sem_repetir_a_versao()
    {
        await using var conn = await mysql.CreateDatabaseAsync();
        await MySqlEventStoreSchema.ApplyAsync(conn, SchemaParts.SameDatabase);

        // o script da GMUD para passar a ter a outbox (eventos indo para outro banco)
        var sql = MySqlEventStoreSchema.GenerateScript(MySqlEventStoreSchema.LatestVersion, SchemaParts.StateDatabase, SchemaParts.SameDatabase);
        Assert.Contains("CREATE TABLE IF NOT EXISTS es_outbox", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("es_streams (", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("INSERT INTO es_schema_history", sql, StringComparison.Ordinal);

        await MySqlEventStoreSchema.ApplyAsync(conn, SchemaParts.StateDatabase);
        Assert.Contains("es_outbox", await ListTablesAsync(conn));
        Assert.Equal((long)MySqlEventStoreSchema.LatestVersion, await ScalarAsync(conn, "SELECT COUNT(*) FROM es_schema_history"));
        Assert.Equal("state,event-log,outbox", await ScalarAsync(conn, "SELECT parts FROM es_schema_history"));
    }

    [Fact]
    public async Task Versao_repetida_no_mesmo_stream_e_rejeitada()
    {
        await using var conn = await mysql.CreateDatabaseAsync();
        await MySqlEventStoreSchema.ApplyAsync(conn);

        await InsertEventAsync(conn, "payment", "p-1", 1);
        var ex = await Assert.ThrowsAsync<MySqlException>(() => InsertEventAsync(conn, "payment", "p-1", 1));
        Assert.Equal(MySqlErrorCode.DuplicateKeyEntry, ex.ErrorCode);

        await InsertEventAsync(conn, "invoice", "p-1", 1);   // mesmo id, outro tipo: permitido
    }

    [Fact]
    public async Task Decimal_no_payload_e_preservado_exatamente()
    {
        await using var conn = await mysql.CreateDatabaseAsync();
        await MySqlEventStoreSchema.ApplyAsync(conn);

        await InsertEventAsync(conn, "payment", "p-1", 1, data: """{"amount":10.50}""");

        Assert.Equal("""{"amount":10.50}""", await ScalarAsync(conn, "SELECT data FROM es_events"));
    }

    [Fact]
    public async Task Payload_que_nao_e_json_e_rejeitado()
    {
        await using var conn = await mysql.CreateDatabaseAsync();
        await MySqlEventStoreSchema.ApplyAsync(conn);

        await Assert.ThrowsAsync<MySqlException>(() => InsertEventAsync(conn, "payment", "p-1", 1, data: "nao-e-json"));
    }

    [Fact]
    public async Task Es_events_pode_ser_particionada_por_stream_sem_mudar_as_chaves()
    {
        await using var conn = await mysql.CreateDatabaseAsync();
        await MySqlEventStoreSchema.ApplyAsync(conn);
        await InsertEventAsync(conn, "payment", "p-1", 1);

        await ExecuteAsync(conn, "ALTER TABLE es_events PARTITION BY KEY(stream_id) PARTITIONS 8");

        Assert.Equal(8L, await ScalarAsync(conn,
            "SELECT COUNT(*) FROM information_schema.partitions WHERE table_schema = DATABASE() AND table_name = 'es_events'"));
        await InsertEventAsync(conn, "payment", "p-1", 2);
        await Assert.ThrowsAsync<MySqlException>(() => InsertEventAsync(conn, "payment", "p-1", 2));   // unicidade mantida
    }

    private static Task InsertEventAsync(MySqlConnection conn, string type, string id, long version, string data = "{}")
        => ExecuteAsync(conn, """
            INSERT INTO es_events (event_id, stream_type, stream_id, version, event_type, data, occurred_at, source)
            VALUES (UUID(), @type, @id, @version, 'test-event', @data, UTC_TIMESTAMP(6), 'api')
            """, ("@type", type), ("@id", id), ("@version", version), ("@data", data));

    private static async Task ExecuteAsync(MySqlConnection conn, string sql, params (string Name, object Value)[] parameters)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var (name, value) in parameters) cmd.Parameters.AddWithValue(name, value);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<object?> ScalarAsync(MySqlConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return await cmd.ExecuteScalarAsync();
    }

    private static async Task<string[]> ListTablesAsync(MySqlConnection conn)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY table_name";
        var list = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync()) list.Add(reader.GetString(0));
        return [.. list];
    }
}
