-- Marraia.EventSourcing — schema MySQL, versão 002
-- Índice da outbox na ordem em que o worker lê (pendentes por id). O índice anterior terminava em available_at, e o
-- MySQL precisava ordenar todos os pendentes a cada lote: com uma fila grande, cada lote ficava caro.

-- @part: outbox
ALTER TABLE es_outbox
    DROP INDEX ix_es_outbox_pending,
    ADD INDEX ix_es_outbox_pending (destination, delivered_at, id);
