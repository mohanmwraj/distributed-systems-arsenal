package com.arsenal.agentic.data;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import com.google.api.gax.paging.Page;
import com.google.cloud.ReadChannel;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;

/**
 * Google Cloud Storage adapter.
 *
 * <p>{@link Storage} is thread-safe and holds the HTTP transport, so it is a singleton bean.
 * {@link ReadChannel} and {@link WriteChannel} are NOT thread-safe; each is used by exactly one
 * thread for its whole life.
 */
public class GcsDocumentStore implements DocumentStore {

    /** Larger resumable-upload chunks mean fewer round trips when streaming big datasets. */
    private static final int UPLOAD_CHUNK_BYTES = 8 * 1024 * 1024;

    private final Storage storage;
    private final String bucket;

    public GcsDocumentStore(Storage storage, String bucket) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.bucket = Objects.requireNonNull(bucket, "bucket");
    }

    @Override
    public List<DocumentRef> list(String prefix, int maxResults) {
        List<DocumentRef> refs = new ArrayList<>();
        Page<Blob> page = storage.list(bucket,
                Storage.BlobListOption.prefix(prefix),
                Storage.BlobListOption.pageSize(Math.min(Math.max(maxResults, 1), 1000)));
        for (Blob blob : page.iterateAll()) {
            if (blob.isDirectory() || blob.getName().endsWith("/")) {
                continue;
            }
            refs.add(new DocumentRef(
                    blob.getName(),
                    blob.getSize() == null ? 0L : blob.getSize(),
                    blob.getContentType(),
                    blob.getUpdateTimeOffsetDateTime(),
                    blob.getGeneration()));
            if (refs.size() >= maxResults) {
                break;
            }
        }
        return refs;
    }

    @Override
    public Optional<String> readText(String name, int maxBytes) {
        try (ReadChannel reader = storage.reader(BlobId.of(bucket, name))) {
            reader.limit(maxBytes);
            InputStream in = Channels.newInputStream(reader);
            byte[] bytes = in.readNBytes(maxBytes);
            // A multi-byte character cut at the byte limit decodes to U+FFFD rather than failing.
            return Optional.of(new String(bytes, StandardCharsets.UTF_8));
        } catch (StorageException e) {
            if (e.getCode() == 404) {
                return Optional.empty();
            }
            throw e;
        } catch (IOException e) {
            if (e.getCause() instanceof StorageException se && se.getCode() == 404) {
                return Optional.empty();
            }
            throw new UncheckedIOException("Failed to read gs://" + bucket + "/" + name, e);
        }
    }

    @Override
    public OutputStream openWriter(String name, String contentType) {
        WriteChannel channel = storage.writer(BlobInfo.newBuilder(bucket, name).setContentType(contentType).build());
        channel.setChunkSize(UPLOAD_CHUNK_BYTES);
        return Channels.newOutputStream(channel);
    }
}
