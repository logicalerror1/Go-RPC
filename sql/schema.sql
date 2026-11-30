CREATE DATABASE IF NOT EXISTS haystack;
USE haystack;

CREATE TABLE IF NOT EXISTS volumes (
    volume_id      BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    store_node_url VARCHAR(255) NOT NULL,
    is_writable    BOOLEAN NOT NULL DEFAULT TRUE,
    current_size   BIGINT UNSIGNED NOT NULL DEFAULT 0,
    created_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS photos (
    photo_id     VARCHAR(64) PRIMARY KEY,
    volume_id    BIGINT UNSIGNED NOT NULL,
    offset       BIGINT UNSIGNED NOT NULL,
    size         BIGINT UNSIGNED NOT NULL,
    content_type VARCHAR(100) NOT NULL,
    is_deleted   BOOLEAN NOT NULL DEFAULT FALSE,
    created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (volume_id) REFERENCES volumes(volume_id),
    INDEX idx_volume (volume_id)
);

-- Seed one default writable volume pointing to the local Photo Store
INSERT INTO volumes (volume_id, store_node_url, is_writable)
VALUES (1, 'http://127.0.0.1:8082', TRUE)
ON DUPLICATE KEY UPDATE store_node_url = VALUES(store_node_url);
