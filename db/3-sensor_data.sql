CREATE TABLE sensor_data (
    id SERIAL PRIMARY KEY,
    device_id INT NOT NULL,
    sensor_name VARCHAR(32) NOT NULL,
    sensor_value numeric NOT NULL,
    received_at timestamp with time zone NOT NULL,
    weight real,
    FOREIGN KEY (device_id) REFERENCES devices(device_id) ON DELETE CASCADE
);
CREATE INDEX sensor_data_received_at_idx ON sensor_data(received_at);
CREATE INDEX sensor_data_stream_time_idx
    ON sensor_data(device_id, sensor_name, received_at, id)
    INCLUDE (sensor_value, weight);
CREATE INDEX sensor_data_stream_weight_idx
    ON sensor_data(device_id, sensor_name, weight DESC)
    INCLUDE (received_at, sensor_value)
    WHERE weight IS NOT NULL;
