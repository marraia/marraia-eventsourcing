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
        .Build();

    public async Task InitializeAsync() => await _container.StartAsync();

    public async Task DisposeAsync() => await _container.DisposeAsync();

    /// <summary>Cria um banco vazio, isolado para um teste, e devolve uma conexão aberta para ele.</summary>
    public async Task<MySqlConnection> CreateDatabaseAsync()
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
        var connection = new MySqlConnection(new MySqlConnectionStringBuilder(root.ConnectionString) { Database = name }.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }
}

[CollectionDefinition(Name)]
public sealed class MySqlTestGroup : ICollectionFixture<MySqlContainerFixture>
{
    public const string Name = "mysql";
}
