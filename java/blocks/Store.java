/*
 * A small JSON file store, safe across processes, for the pretend outside systems: `blocks/store.py` in Java.
 *
 * Several workers may write at once, of either language. All of them take a lock on the file `<name>.lock` beside the
 * data file first; `blocks/store.py` takes the same lock.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/** Files of the stand-in systems, read and changed under a lock. */
public final class Store {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final TypeReference<LinkedHashMap<String, Object>> RECORDS =
      new TypeReference<LinkedHashMap<String, Object>>() {};

  /** For each file, what one thread of this program holds at a time: a file lock is the whole program's. */
  private static final Map<Path, Object> ONE_THREAD = new ConcurrentHashMap<>();

  private Store() {}

  /**
   * Read the file, let {@code change} modify the data, save it, and return what {@code change} returned.
   *
   * @param path The JSON file. It is made when it does not exist.
   * @param change Changes the data in place.
   * @param <T> What {@code change} returns.
   * @return Whatever {@code change} returned.
   */
  public static <T> T update(Path path, Function<Map<String, Object>, T> change) {
    return locked(
        path,
        () -> {
          try {
            Map<String, Object> data = parse(path);
            T result = change.apply(data);
            Files.write(path, JSON.writer(new AsPython()).writeValueAsBytes(data));
            return result;
          } catch (IOException failed) {
            throw new UncheckedIOException(failed);
          }
        });
  }

  /**
   * Read the whole file under the lock. It is empty when the file does not exist.
   *
   * @param path The JSON file.
   * @return The file's data.
   */
  public static Map<String, Object> read(Path path) {
    if (!Files.exists(path)) {
      return new LinkedHashMap<>();
    }
    return locked(
        path,
        () -> {
          try {
            return parse(path);
          } catch (IOException failed) {
            throw new UncheckedIOException(failed);
          }
        });
  }

  /**
   * Do something to a file while no other thread and no other program does: the file's folder is made first.
   *
   * @param path The file that is read or changed.
   * @param work What to do.
   * @param <T> What {@code work} returns.
   * @return Whatever {@code work} returned.
   */
  @SuppressWarnings("try") // the lock is held until the block ends, and nothing in the block names it
  public static <T> T locked(Path path, Supplier<T> work) {
    Path beside = path.resolveSibling(path.getFileName() + ".lock");
    synchronized (ONE_THREAD.computeIfAbsent(path.toAbsolutePath().normalize(), unused -> new Object())) {
      try {
        Files.createDirectories(path.toAbsolutePath().getParent());
        try (FileChannel channel = FileChannel.open(beside, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            FileLock held = channel.lock()) {
          return work.get();
        }
      } catch (IOException failed) {
        throw new UncheckedIOException(failed);
      }
    }
  }

  private static Map<String, Object> parse(Path path) throws IOException {
    if (!Files.exists(path)) {
      return new LinkedHashMap<>();
    }
    String text = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    return text.trim().isEmpty() ? new LinkedHashMap<>() : JSON.readValue(text, RECORDS);
  }

  /** The layout of Python's {@code json.dump(data, file, indent=1)}. */
  private static final class AsPython extends DefaultPrettyPrinter {
    private static final long serialVersionUID = 1L;

    AsPython() {
      DefaultIndenter one = new DefaultIndenter(" ", "\n");
      indentObjectsWith(one);
      indentArraysWith(one);
    }

    @Override
    public DefaultPrettyPrinter createInstance() {
      return new AsPython();
    }

    @Override
    public void writeObjectFieldValueSeparator(JsonGenerator generator) throws IOException {
      generator.writeRaw(": ");
    }

    @Override
    public void writeEndObject(JsonGenerator generator, int entries) throws IOException {
      _nesting -= 1;
      if (entries > 0) {
        _objectIndenter.writeIndentation(generator, _nesting);
      }
      generator.writeRaw('}');
    }

    @Override
    public void writeEndArray(JsonGenerator generator, int values) throws IOException {
      _nesting -= 1;
      if (values > 0) {
        _arrayIndenter.writeIndentation(generator, _nesting);
      }
      generator.writeRaw(']');
    }
  }
}
