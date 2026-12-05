using MySqlConnector;
using Testcontainers.MySql;

namespace Marraia.EventSourcing.MySql.Tests;

/// <summary>MySQL 8.0 em container, a mesma versão principal do Google Cloud SQL.</summary>
public sealed class MySqlContainerFixture : IAsyncLifetime
{
    private readonly MySqlContainer _container = new MySqlBuilder("mysql:8.0")
        .WithDatabase("es_tests")
        .WithUsername("es")
        .WithPassword("es")
        // Cada teste usa um banco próprio, e cada banco tem o seu pool de conexões: o padrão (151) não basta.
        .WithCommand("--max-connections=2000")
        .Build();

    public async Task InitializeAsync() => await _container.StartAsync();

    public async Task DisposeAsync() => await _container.DisposeAsync();

    /// <summary>Cria um banco vazio, isolado para um teste, e devolve uma conexão aberta para ele.</summary>
    public async Task<MySqlConnection> CreateDatabaseAsync()
    {
        var name = await CreateEmptyDatabaseAsync();
        var connection = new MySqlConnection(ConnectionString(name));
        await connection.OpenAsync();
        return connection;
    }

    /// <summary>String de conexão (MySqlConnector e MySql.Data aceitam o mesmo formato) para um banco.</summary>
    public string ConnectionString(string database)
    {
        // Formato aceito pelos dois drivers (o MySql.Data não aceita os nomes com espaço que o MySqlConnector gera).
        var b = new MySqlConnectionStringBuilder(_container.GetConnectionString());
        return $"Server={b.Server};Port={b.Port};Database={database};User ID=root;Password=es;SslMode=Disabled;AllowPublicKeyRetrieval=True";
    }

    /// <summary>Cria um banco vazio e devolve o nome.</summary>
    public async Task<string> CreateEmptyDatabaseAsync()
    {
        var name = "t_" + Guid.NewGuid().ToString("N")[..12];
        var root = new MySqlConnectionStringBuilder(_container.GetConnectionString()) { UserID = "root", Password = "es", Database = "" };
        await using (var admin = new MySqlConnection(root.ConnectionString))
        {
            await admin.OpenAsync();
            await using var cmd = admin.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE {name}";
            await cmd.ExecuteNonQueryAsync();
        }
        return name;
    }
}

[CollectionDefinition(Name)]
public sealed class MySqlTestGroup : ICollectionFixture<MySqlContainerFixture>
{
    public const string Name = "mysql";
}
