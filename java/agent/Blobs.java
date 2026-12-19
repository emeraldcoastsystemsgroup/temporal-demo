/*
 * Large values kept beside Temporal, and a reference to each in the history: the claim check. `agent/blobs.py` in Java.
 *
 * Temporal stores at most 2 MB in one value, and a conversation's context only grows. So the context, and every tool's
 * output that is longer than a preview, is written here, and the workflow and its activities pass a `BlobRef` with a
 * short preview instead. A value's name is its SHA-256, so the same value is kept once, a reference never points at a
 * value that changed, and a value read back is checked against its name.
 *
 * The files are `STATE_DIR/blobs/<scope>/<sha256>`, one folder for each conversation, the same files Python writes and
 * reads: a value one language kept, the other reads. `key_epoch` is 0: the agent's values are not encrypted yet.
 * `handles` keeps sealed values with the same store, in a folder of its own and under the epoch of the key that sealed
 * them (`java/handles/Sealed.java`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.BlobRef;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.regex.Pattern;

/** The values kept beside the history, by their SHA-256. */
public final class Blobs {
  /** What a scope may be called: it becomes the name of a folder. */
  public static final Pattern SCOPE = Pattern.compile("[A-Za-z0-9_-]{1,80}");

  /** What a value's name is: its SHA-256, in hex. */
  public static final Pattern NAME = Pattern.compile("[0-9a-f]{64}");

  /** The key epoch new values are written with. 0: in the clear. */
  public static final int EPOCH = 0;

  private Blobs() {}

  /** A value that is not there, or not the one its reference names. Python's {@code BlobError}. */
  public static final class BlobError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    BlobError(String message) {
      super(message);
    }
  }

  /** A text made small enough for the history: its beginning, and the reference to all of it. */
  public static final class Kept {
    /** The text, or its beginning. */
    public final String preview;

    /** All of it, or null when the text is short. */
    public final BlobRef full;

    Kept(String preview, BlobRef full) {
      this.preview = preview;
      this.full = full;
    }
  }

  /**
   * Keep a value, once.
   *
   * @param data The value.
   * @param scope The conversation it belongs to.
   * @return The reference to it.
   * @throws IllegalArgumentException The scope cannot be the name of a folder (a {@code ValueError} in Python).
   */
  public static BlobRef put(byte[] data, String scope) {
    return put(data, scope, EPOCH, Shared.STATE_DIR);
  }

  /**
   * Keep a value, once, in another folder and under the epoch of the key that sealed it.
   *
   * @param data The value, as it is to be kept: in the clear, or already sealed.
   * @param scope What it belongs to: a conversation, or an agent.
   * @param epoch The key epoch it is sealed with. 0: in the clear.
   * @param folder The folder that holds {@code blobs/}.
   * @return The reference to it.
   * @throws IllegalArgumentException The scope cannot be the name of a folder (a {@code ValueError} in Python).
   */
  public static BlobRef put(byte[] data, String scope, int epoch, Path folder) {
    String cid = sha256(data);
    BlobRef ref = new BlobRef(cid, epoch, scope);
    Path path = path(ref, folder);
    if (!Files.exists(path)) {
      try {
        Files.createDirectories(path.getParent());
        Path draft = path.resolveSibling("." + cid + "." + pid());
        Files.write(draft, data);
        // In one move, so a reader never sees half of it.
        Files.move(draft, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (IOException failed) {
        throw new UncheckedIOException(failed);
      }
    }
    return ref;
  }

  /**
   * Read a value back, and check that it is the one the reference names.
   *
   * @param ref The reference.
   * @return The value.
   * @throws BlobError It is not there, or it is another one.
   */
  public static byte[] get(BlobRef ref) {
    return get(ref, Shared.STATE_DIR);
  }

  /**
   * Read a value back from another folder, and check that it is the one the reference names.
   *
   * @param ref The reference.
   * @param folder The folder that holds {@code blobs/}.
   * @return The value, as it was kept.
   * @throws BlobError It is not there, or it is another one.
   */
  public static byte[] get(BlobRef ref, Path folder) {
    byte[] data;
    try {
      data = Files.readAllBytes(path(ref, folder));
    } catch (IOException gone) {
      throw new BlobError("the value " + Text.first(ref.cid, 12) + " of " + ref.scope + " is not kept here any more");
    }
    if (!sha256(data).equals(ref.cid)) {
      throw new BlobError(
          "the value " + Text.first(ref.cid, 12) + " of " + ref.scope + " was changed after it was written");
    }
    return data;
  }

  /**
   * Keep a value as JSON, written as Python's {@code json.dumps(value, ensure_ascii=False)} writes it, so that the
   * same value has the same name in both languages.
   *
   * @param value Anything made of maps, lists, texts, numbers and truth values.
   * @param scope The conversation it belongs to.
   * @return The reference to it.
   */
  public static BlobRef putJson(Object value, String scope) {
    return put(Text.dumps(value, false, false).getBytes(StandardCharsets.UTF_8), scope);
  }

  /**
   * Read a value that {@code putJson} kept.
   *
   * @param ref The reference.
   * @return The value.
   */
  public static Object getJson(BlobRef ref) {
    return Text.parse(new String(get(ref), StandardCharsets.UTF_8));
  }

  /**
   * Make a text small enough for the history: a short one as it is, a long one as its beginning and a reference.
   *
   * @param text The text.
   * @param scope The conversation it belongs to.
   * @return The preview, and the reference to all of it, or null when the text is short.
   */
  public static Kept keep(String text, String scope) {
    if (text.codePointCount(0, text.length()) <= Shared.PREVIEW) {
      return new Kept(text, null);
    }
    return new Kept(Text.first(text, Shared.PREVIEW), put(text.getBytes(StandardCharsets.UTF_8), scope));
  }

  /**
   * Read the text that {@code keep} made small again.
   *
   * @param preview The preview.
   * @param ref The reference to all of it, or null.
   * @return All of the text.
   */
  public static String whole(String preview, BlobRef ref) {
    return ref == null ? preview : new String(get(ref), StandardCharsets.UTF_8);
  }

  /**
   * Find a value's file.
   *
   * @param ref The reference.
   * @return The file.
   * @throws IllegalArgumentException The scope or the name cannot be part of a path.
   */
  public static Path path(BlobRef ref) {
    return path(ref, Shared.STATE_DIR);
  }

  /**
   * Find a value's file in another folder.
   *
   * @param ref The reference.
   * @param folder The folder that holds {@code blobs/}.
   * @return The file.
   * @throws IllegalArgumentException The scope or the name cannot be part of a path.
   */
  public static Path path(BlobRef ref, Path folder) {
    if (!SCOPE.matcher(ref.scope).matches() || !NAME.matcher(ref.cid).matches()) {
      throw new IllegalArgumentException(ref.scope + "/" + ref.cid + " is not a value's name");
    }
    return folder.resolve("blobs").resolve(ref.scope).resolve(ref.cid);
  }

  private static String sha256(byte[] data) {
    try {
      StringBuilder hex = new StringBuilder();
      for (byte one : MessageDigest.getInstance("SHA-256").digest(data)) {
        hex.append(String.format("%02x", one & 0xff));
      }
      return hex.toString();
    } catch (NoSuchAlgorithmException none) {
      throw new IllegalStateException(none);
    }
  }

  /** Name this process, so that two writers of the same value never write the same draft. */
  private static String pid() {
    String name = ManagementFactory.getRuntimeMXBean().getName();
    return name.contains("@") ? name.substring(0, name.indexOf('@')) : name;
  }
}
