package org.example.S3;

import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;

public class S3Storage implements AutoCloseable{

    private final S3Client s3;

    public S3Storage(Region region) {

        this.s3 = S3Client.builder()
                          .region(region)
                          .credentialsProvider(DefaultCredentialsProvider.create())
                          .build();
    }

    public boolean exists(String bucket, String key) {

        try {

            s3.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());
            return true;

        } catch (S3Exception e) {

            if (e instanceof NoSuchKeyException || e.statusCode() == 404) {
                return false;
            }

            throw e;
        }
    }

    public File downloadToTemp(String bucket, String key) throws IOException {

        GetObjectRequest req = GetObjectRequest.builder().bucket(bucket).key(key).build();

        try (ResponseInputStream<GetObjectResponse> in = s3.getObject(req)) {

            File tmp = File.createTempFile("s3-", ".parquet");

            try (FileOutputStream out = new FileOutputStream(tmp)) {
                in.transferTo(out);
            }

            return tmp;
        }
    }

    /** Overwrite simples */
    public void upload(String bucket, String key, File file, String contentType) {

        s3.putObject(PutObjectRequest.builder()
                                     .bucket(bucket).key(key).contentType(contentType).build(),
                     RequestBody.fromFile(file.toPath()));

        System.out.printf("✓ Upload overwrite: s3://%s/%s (%d bytes)%n", bucket, key, size(file));

    }

    private static long size(File f) {
        try { return Files.size(f.toPath()); } catch (Exception e) { return -1; }
    }

    @Override public void close() { s3.close(); }
}