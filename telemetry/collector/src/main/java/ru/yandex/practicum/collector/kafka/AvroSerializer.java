package ru.yandex.practicum.collector.kafka;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;

public class AvroSerializer implements Serializer<SpecificRecord> {

    @Override
    public byte[] serialize(String topic, SpecificRecord data) {
        if (data == null) {
            return null;
        }

        try (ByteArrayOutputStream output =
                     new ByteArrayOutputStream()) {

            SpecificDatumWriter<SpecificRecord> writer =
                    new SpecificDatumWriter<>(data.getSchema());

            BinaryEncoder encoder =
                    EncoderFactory.get().binaryEncoder(output, null);

            writer.write(data, encoder);
            encoder.flush();

            return output.toByteArray();

        } catch (Exception e) {
            throw new SerializationException(
                    "Failed to serialize Avro record for topic: " + topic,
                    e
            );
        }
    }
}