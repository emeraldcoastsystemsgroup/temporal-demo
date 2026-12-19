/*
 * `Codec`: encrypt every value a workflow stores before it leaves the worker. `blocks/codec.py` in Java.
 *
 * A codec sits between your code and the network. Inputs, results, signals and error messages are encrypted on the
 * way out and decrypted on the way in, so workflow and activity code never notices, and the Temporal Service stores
 * ciphertext it has no key for. Whoever holds the key can still read a history: that is what a codec server is for
 * (`demo/app.py` serves one at `/codec`, which Temporal's Web UI can be pointed at).
 *
 * Cipher: AES-256-GCM with a fresh 96-bit nonce per value, which also detects tampering. The key, the cipher and the
 * layout of an encrypted payload are those of `blocks/codec.py`, so a Python worker, a Java worker and the codec
 * server read what any of them wrote.
 *
 * Keys are rotated with a keyring: one active key seals everything from now on, and retired keys stay for reading, so a
 * workflow that is still running replays the values it stored before the rotation. {@code load} reads the keyring from
 * the environment, with the names {@code blocks/codec.py} reads: {@code PAYROLL_KEY} the active key in base64,
 * {@code PAYROLL_KEY_ID} its name, {@code PAYROLL_KEY_RETIRED} the retired ones as {@code name=base64,name=base64}.
 *
 *     ./bin/java blocks.Codec seal PAYROLL_KEY payload.key < payloads      encrypt each line's payload
 *     ./bin/java blocks.Codec open PAYROLL_KEY payload.key < payloads      decrypt each line's payload
 *
 * The program is what the tests use to compare this codec with Python's. A payload is one line: its bytes in base64.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.temporal.api.common.v1.Payload;
import io.temporal.common.converter.CodecDataConverter;
import io.temporal.common.converter.DataConverter;
import io.temporal.payload.codec.PayloadCodec;
import io.temporal.payload.codec.PayloadCodecException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Encrypts whole payloads, metadata included, with one named key, and opens those of retired keys as well.
 *
 * <p>The key's name travels with each payload in the clear, and is sealed into it: a value names the key that opens it,
 * and cannot be passed off under another name.
 */
public final class Codec implements PayloadCodec {
  /** Marks an encrypted payload, so a reader knows to decrypt it and a reader without the key can say so. */
  public static final ByteString ENCODING = ByteString.copyFromUtf8("binary/encrypted");

  /** How long the nonce is that begins every encrypted value. */
  public static final int NONCE_BYTES = 12;

  /** The name the demo's key has when none is given. */
  public static final String DEFAULT_KEY_ID = "demo-key-1";

  private static final int KEY_BYTES = 32;
  private static final int TAG_BITS = 128;
  private static final String CIPHER = "AES/GCM/NoPadding";
  private static final SecureRandom RANDOM = new SecureRandom();

  private final SecretKeySpec key;
  private final ByteString keyId;
  private final Map<ByteString, SecretKeySpec> keys = new HashMap<>();

  /**
   * Keep the key under the demo's name for it.
   *
   * @param key The 256-bit key.
   */
  public Codec(byte[] key) {
    this(key, DEFAULT_KEY_ID);
  }

  /**
   * Keep the key and its name.
   *
   * @param key The 256-bit key.
   * @param keyId The key's name, written next to each encrypted value so that a reader knows which key to use.
   */
  public Codec(byte[] key, String keyId) {
    this(key, keyId, Collections.<String, byte[]>emptyMap());
  }

  /**
   * Keep the active key, its name, and the retired keys.
   *
   * @param key The 256-bit key that seals from now on.
   * @param keyId The key's name, written next to each encrypted value so that a reader knows which key to use.
   * @param retired Keys that sealed values earlier, by name: they open those values and seal nothing.
   */
  public Codec(byte[] key, String keyId, Map<String, byte[]> retired) {
    for (Map.Entry<String, byte[]> old : retired.entrySet()) {
      keys.put(ByteString.copyFromUtf8(old.getKey()), new SecretKeySpec(old.getValue(), "AES"));
    }
    this.key = new SecretKeySpec(key, "AES");
    this.keyId = ByteString.copyFromUtf8(keyId);
    keys.put(this.keyId, this.key);
  }

  /**
   * Encrypt on the way out of the process.
   *
   * @param payloads The values that are about to leave this process.
   * @return The same values, encrypted.
   */
  @Override
  public List<Payload> encode(List<Payload> payloads) {
    List<Payload> sealed = new ArrayList<>(payloads.size());
    for (Payload payload : payloads) {
      sealed.add(seal(payload));
    }
    return sealed;
  }

  /**
   * Decrypt on the way in.
   *
   * @param payloads The values that arrived from Temporal.
   * @return The same values, readable.
   */
  @Override
  public List<Payload> decode(List<Payload> payloads) {
    List<Payload> opened = new ArrayList<>(payloads.size());
    for (Payload payload : payloads) {
      opened.add(open(payload));
    }
    return opened;
  }

  /**
   * Encrypt one payload.
   *
   * @param payload The value to encrypt.
   * @return A payload that holds the encrypted value and the key's name.
   */
  public Payload seal(Payload payload) {
    byte[] nonce = new byte[NONCE_BYTES];
    RANDOM.nextBytes(nonce);
    byte[] sealed;
    try {
      sealed = cipher(Cipher.ENCRYPT_MODE, nonce, key, keyId).doFinal(payload.toByteArray());
    } catch (GeneralSecurityException failed) {
      throw new PayloadCodecException(failed);
    }
    return Payload.newBuilder()
        .putMetadata("encoding", ENCODING)
        .putMetadata("key-id", keyId)
        .setData(ByteString.copyFrom(nonce).concat(ByteString.copyFrom(sealed)))
        .build();
  }

  /**
   * Decrypt one payload. Anything this codec did not encrypt is returned as it is.
   *
   * @param payload The value to decrypt.
   * @return The original payload.
   * @throws IllegalArgumentException It was encrypted with a key this codec does not have, active or retired.
   * @throws PayloadCodecException It was changed after it was encrypted, or encrypted with another key of this name.
   */
  public Payload open(Payload payload) {
    if (!ENCODING.equals(payload.getMetadataMap().get("encoding"))) {
      return payload;
    }
    ByteString named = payload.getMetadataMap().get("key-id");
    SecretKeySpec opens = named == null ? null : keys.get(named);
    if (opens == null) {
      throw new IllegalArgumentException("no key '" + (named == null ? "?" : named.toStringUtf8()) + "' here");
    }
    byte[] data = payload.getData().toByteArray();
    try {
      byte[] nonce = Arrays.copyOfRange(data, 0, Math.min(NONCE_BYTES, data.length));
      byte[] sealed = Arrays.copyOfRange(data, nonce.length, data.length);
      return Payload.parseFrom(cipher(Cipher.DECRYPT_MODE, nonce, opens, named).doFinal(sealed));
    } catch (GeneralSecurityException | InvalidProtocolBufferException failed) {
      throw new PayloadCodecException(failed);
    }
  }

  /** Make the cipher for one value. The key's name is bound to the value: it cannot be swapped for another. */
  private static Cipher cipher(int mode, byte[] nonce, SecretKeySpec with, ByteString name)
      throws GeneralSecurityException {
    Cipher cipher = Cipher.getInstance(CIPHER);
    cipher.init(mode, with, new GCMParameterSpec(TAG_BITS, nonce));
    cipher.updateAAD(name.toByteArray());
    return cipher;
  }

  /**
   * Make a codec from the keyring an application is given: the active key, its name and the retired keys.
   *
   * @param variable The environment variable of the active key, in base64. {@code <variable>_ID} holds its name, and
   *     {@code <variable>_RETIRED} the retired keys ({@code retiredKeys}).
   * @param path The file that holds the demo's key, when the variable is empty ({@code loadKey}).
   * @return The codec.
   */
  public static Codec load(String variable, Path path) {
    return new Codec(loadKey(variable, path), keyIdOf(variable), retiredKeys(variable + "_RETIRED"));
  }

  /** Read the active key's name from {@code <variable>_ID}, or the demo's name when it is empty. */
  private static String keyIdOf(String variable) {
    String named = System.getenv(variable + "_ID");
    return named == null || named.isEmpty() ? DEFAULT_KEY_ID : named;
  }

  /**
   * Read the retired keys from an environment variable: {@code name=base64,name=base64}, or nothing.
   *
   * @param variable The environment variable.
   * @return Each retired key by its name.
   * @throws IllegalArgumentException An entry is not written {@code name=base64}.
   */
  public static Map<String, byte[]> retiredKeys(String variable) {
    Map<String, byte[]> found = new LinkedHashMap<>();
    String text = System.getenv(variable);
    for (String entry : (text == null ? "" : text).split(",")) {
      String trimmed = entry.trim();
      if (trimmed.isEmpty()) {
        continue;
      }
      int equals = trimmed.indexOf('=');
      if (equals <= 0 || equals == trimmed.length() - 1) {
        throw new IllegalArgumentException(variable + ": each retired key is written name=base64");
      }
      found.put(trimmed.substring(0, equals), Base64.getMimeDecoder().decode(trimmed.substring(equals + 1)));
    }
    return found;
  }

  /**
   * Read the 256-bit key: from an environment variable (base64) or, for the demo, a file made on first use.
   *
   * <p>In production the key comes from a key management service and never sits on disk beside the code.
   *
   * @param variable The environment variable that may hold the key, in base64.
   * @param path The file that holds the demo's key. Python's workers and the pages read the same file.
   * @return The key's 32 bytes.
   */
  public static byte[] loadKey(String variable, Path path) {
    String text = System.getenv(variable);
    if (text != null && !text.isEmpty()) {
      return Base64.getMimeDecoder().decode(text);
    }
    try {
      if (!Files.exists(path)) {
        Path folder = path.toAbsolutePath().getParent();
        Files.createDirectories(folder);
        Path fresh = Files.createTempFile(folder, "key", null); // created readable by this user only
        try {
          byte[] made = new byte[KEY_BYTES];
          RANDOM.nextBytes(made);
          Files.write(fresh, made);
          Files.createLink(path, fresh);
        } catch (FileAlreadyExistsException first) {
          // another process got there first: use its key
        } finally {
          Files.delete(fresh);
        }
      }
      return Files.readAllBytes(path);
    } catch (IOException failed) {
      throw new UncheckedIOException(failed);
    }
  }

  /**
   * Make the demo's converter encrypt, error messages and stack traces included.
   *
   * @param codec What encrypts and decrypts the payloads.
   * @return A converter for {@code Connect.connect} and {@code Runner.With}.
   */
  public static DataConverter encryptedConverter(PayloadCodec codec) {
    return new CodecDataConverter(Connect.converter(), Collections.singletonList(codec), true);
  }

  /**
   * Encrypt or decrypt the payloads on standard input, one to a line in base64, and print each the same way.
   *
   * <p>A payload that cannot be opened is answered with a line that begins with {@code !} and says why.
   *
   * @param line {@code seal} or {@code open}, the variable that may hold the key, the key's file, and the key's name
   *     if it is not the one in {@code <variable>_ID}. The retired keys are those of {@code <variable>_RETIRED}.
   * @throws IOException The payloads cannot be read.
   */
  public static void main(String[] line) throws IOException {
    boolean seal = line.length > 0 && line[0].equals("seal");
    if (line.length < 3 || line.length > 4 || !(seal || line[0].equals("open"))) {
      System.err.println("usage: blocks.Codec seal|open <variable> <key file> [<key id>]");
      System.exit(2);
    }
    String name = line.length == 4 ? line[3] : keyIdOf(line[1]);
    Codec codec = new Codec(loadKey(line[1], Paths.get(line[2])), name, retiredKeys(line[1] + "_RETIRED"));
    PrintStream out = new PrintStream(System.out, false, "UTF-8");
    BufferedReader given = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String text = given.readLine(); text != null; text = given.readLine()) {
      try {
        Payload payload = Payload.parseFrom(Base64.getDecoder().decode(text.trim()));
        Payload changed = seal ? codec.seal(payload) : codec.open(payload);
        out.println(Base64.getEncoder().encodeToString(changed.toByteArray()));
      } catch (IllegalArgumentException | PayloadCodecException refused) {
        out.println("!" + (refused instanceof PayloadCodecException ? "cannot be opened" : refused.getMessage()));
      }
    }
    out.flush();
  }
}
