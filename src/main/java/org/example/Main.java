package org.example;

import org.example.S3.S3Storage;
import org.example.S3.UpsertService;
import org.example.parquet.Event;
import software.amazon.awssdk.regions.Region;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

public class Main {

    public static void main(String[] args) throws IOException {

        String bucket = System.getenv().getOrDefault("DEMO_BUCKET", "projeto-parquet");
        String datasetPrefix = "events/";
        Region region = Region.US_EAST_2;

        // === DADOS DE EXEMPLO (2 datas x 2 países) ===
        LocalDate d1 = LocalDate.now();
        LocalDate d2 = d1.minusDays(1);

        List<Event> eventsToSave = List.of(
                new Event(1, "ana", 19.9, Instant.now(), d1, "BR"),
                new Event(2, "joao", 42.0, Instant.now(), d1, "BR"),
                new Event(3, "paula", 10.5, Instant.now(), d1, "US"),
                new Event(4, "maria", 77.7, Instant.now(), d2, "BR"),
                new Event(5, "carlos", 12.3, Instant.now(), d2, "US"),
                new Event(6, "michael", 14.3, Instant.now(), d1, "BR"),
                new Event(7, "kelly", 11.41, Instant.now(), d2, "US")
        );

        try (S3Storage s3 = new S3Storage(region)) {

            UpsertService upsert = new UpsertService(s3, bucket, datasetPrefix);
            upsert.upsertBatch(eventsToSave);

        }

        System.out.println("Fluxo de UPSERT concluído");
    }
}