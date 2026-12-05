-- Marraia.EventSourcing — schema MySQL, versão 001
-- Compatível com MySQL 8.0+ (Google Cloud SQL). Só cria tabelas novas com prefixo es_; nunca altera tabelas suas.
-- Chaves pensadas para permitir, depois, PARTITION BY KEY(stream_id) sem mudar nenhuma chave
-- (no MySQL, toda chave única de uma tabela particionada precisa conter a coluna de particionamento).

CREATE TABLE IF NOT EXISTS es_schema_history (
    version      INT          NOT NULL,
    description  VARCHAR(200) NOT NULL,
    checksum     CHAR(64)     CHARACTER SET ascii NOT NULL,
    applied_at   DATETIME(6)  NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
    PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- O log de eventos (append-only: a aplicação só precisa de INSERT e SELECT aqui).
-- data/metadata/row_image são LONGTEXT + JSON_VALID, e não o tipo JSON, porque o tipo JSON normaliza decimais (10.50 -> 10.5).
CREATE TABLE IF NOT EXISTS es_events (
    position        BIGINT       NOT NULL AUTO_INCREMENT,
    event_id        CHAR(36)     CHARACTER SET ascii NOT NULL,
    stream_type     VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    stream_id       VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    version         BIGINT       NOT NULL,
    partition_key   VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    event_type      VARCHAR(150) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    schema_version  INT          NOT NULL DEFAULT 1,
    data            LONGTEXT     NOT NULL,
    metadata        LONGTEXT     NULL,
    row_image       LONGTEXT     NULL,
    occurred_at     DATETIME(6)  NOT NULL,
    performed_by    VARCHAR(200) NULL,
    correlation_id  VARCHAR(100) CHARACTER SET ascii NULL,
    causation_id    VARCHAR(100) CHARACTER SET ascii NULL,
    source          VARCHAR(50)  CHARACTER SET ascii NOT NULL,
    PRIMARY KEY (position, stream_id),
    UNIQUE KEY ux_es_events_stream_version (stream_type, stream_id, version),
    UNIQUE KEY ux_es_events_event_id (stream_id, event_id),
    KEY ix_es_events_partition (stream_type, partition_key, occurred_at),
    CONSTRAINT ck_es_events_data      CHECK (JSON_VALID(data)),
    CONSTRAINT ck_es_events_metadata  CHECK (metadata IS NULL OR JSON_VALID(metadata)),
    CONSTRAINT ck_es_events_row_image CHECK (row_image IS NULL OR JSON_VALID(row_image)),
    CONSTRAINT ck_es_events_version   CHECK (version > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Controle de escrita: um registro por entidade. Fica SEMPRE no mesmo banco do estado.
-- row_hash/hash_version/row_image só são usados no modo Histórico de eventos.
CREATE TABLE IF NOT EXISTS es_streams (
    stream_type     VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    stream_id       VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    partition_key   VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    version         BIGINT       NOT NULL,
    status          VARCHAR(20)  CHARACTER SET ascii NOT NULL DEFAULT 'active',
    row_hash        CHAR(32)     CHARACTER SET ascii NULL,
    hash_version    SMALLINT     NULL,
    row_image       LONGTEXT     NULL,
    created_at      DATETIME(6)  NOT NULL,
    updated_at      DATETIME(6)  NOT NULL,
    PRIMARY KEY (stream_type, stream_id),
    KEY ix_es_streams_partition (stream_type, partition_key),
    CONSTRAINT ck_es_streams_status    CHECK (status IN ('active', 'deleted')),
    CONSTRAINT ck_es_streams_row_image CHECK (row_image IS NULL OR JSON_VALID(row_image))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Saída transacional: eventos para o log em outro banco ('event-log') e para integração ('integration').
CREATE TABLE IF NOT EXISTS es_outbox (
    id              BIGINT       NOT NULL AUTO_INCREMENT,
    destination     VARCHAR(30)  CHARACTER SET ascii NOT NULL,
    event_id        CHAR(36)     CHARACTER SET ascii NOT NULL,
    stream_type     VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    stream_id       VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    version         BIGINT       NOT NULL,
    payload         LONGTEXT     NOT NULL,
    created_at      DATETIME(6)  NOT NULL,
    available_at    DATETIME(6)  NOT NULL,
    attempts        INT          NOT NULL DEFAULT 0,
    locked_until    DATETIME(6)  NULL,
    lock_owner      VARCHAR(100) CHARACTER SET ascii NULL,
    delivered_at    DATETIME(6)  NULL,
    last_error      VARCHAR(1000) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ux_es_outbox_event (destination, event_id),
    KEY ix_es_outbox_pending (destination, delivered_at, available_at),
    CONSTRAINT ck_es_outbox_destination CHECK (destination IN ('event-log', 'integration')),
    CONSTRAINT ck_es_outbox_payload     CHECK (JSON_VALID(payload))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Posição de cada projeção em segundo plano.
CREATE TABLE IF NOT EXISTS es_checkpoints (
    name        VARCHAR(150) CHARACTER SET ascii NOT NULL,
    position    BIGINT       NOT NULL,
    updated_at  DATETIME(6)  NOT NULL,
    PRIMARY KEY (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Marcadores internos (ex.: carga inicial concluída).
CREATE TABLE IF NOT EXISTS es_settings (
    name        VARCHAR(150) CHARACTER SET ascii NOT NULL,
    value       VARCHAR(1000) NOT NULL,
    updated_at  DATETIME(6)  NOT NULL,
    PRIMARY KEY (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Chaves por titular para dados pessoais (crypto-shredding, v1). Esquecer = apagar encrypted_key.
CREATE TABLE IF NOT EXISTS es_subject_keys (
    subject_id     VARCHAR(150) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    encrypted_key  VARBINARY(512) NULL,
    key_version    INT          NOT NULL DEFAULT 1,
    created_at     DATETIME(6)  NOT NULL,
    forgotten_at   DATETIME(6)  NULL,
    PRIMARY KEY (subject_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
