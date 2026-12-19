/*
 * The sealed store: an agent's values, encrypted with that agent's key and kept beside Temporal. `handles/sealed.py`
 * in Java.
 *
 * {@code put} seals a value with the agent's active key (AES-256-GCM, a fresh 96-bit nonce, and the handle's scope and
 * epoch bound in as associated data, so a sealed value cannot be passed off as another agent's or another epoch's) and
 * keeps it with the agent's content-addressed store ({@code agent.Blobs}) in {@code STATE_DIR/blobs/<agent>/}. The
 * name of a value is the SHA-256 of the sealed bytes, not of the plaintext: a handle says nothing about what it holds.
 * The bytes are those Python writes, so a value one language sealed, the other opens.
 *
 * {@code get} opens a value with the key of the handle's epoch. A worker that holds no key for that agent or that epoch
 * refuses with a failure of the type {@code NoKey} that is not retried: another try would not find a key either.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Blobs;
import agent.Shared.BlobRef;
import handles.Keys.Keyring;
import io.temporal.failure.ApplicationFailure;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/** An agent's values, sealed. */
public final class Sealed {
  /** How long the nonce is that begins every sealed value. */
  public static final int NONCE_BYTES = 12;

  /** The type of the failure when no key here opens a handle, the same in every language. */
  public static final String NO_KEY = "NoKey";

  private static final int TAG_BITS = 128;
  private static final String CIPHER = "AES/GCM/NoPadding";
  private static final SecureRandom RANDOM = new SecureRandom();

  private Sealed() {}

  /**
   * Make what is bound into a sealed value besides its key: the handle's scope and epoch, {@code a/epoch-2}.
   *
   * @param agent The agent the value belongs to.
   * @param epoch The epoch of the key that seals it.
   * @return The associated data.
   */
  public static byte[] bound(String agent, int epoch) {
    return (agent + "/" + Keys.epochName(epoch)).getBytes(StandardCharsets.UTF_8);
  }

  /**
   * Seal a value with the agent's active key and keep it in the agent's folder.
   *
   * @param data The plaintext.
   * @param keyring The keyring of the agent the value belongs to.
   * @return The handle: the sealed value's name, the epoch of the key that sealed it, and the agent.
   */
  public static BlobRef put(byte[] data, Keyring keyring) {
    byte[] nonce = new byte[NONCE_BYTES];
    RANDOM.nextBytes(nonce);
    byte[] sealed;
    try {
      Cipher cipher = cipher(Cipher.ENCRYPT_MODE, keyring.key(keyring.epoch()), nonce);
      cipher.updateAAD(bound(keyring.agent(), keyring.epoch()));
      sealed = cipher.doFinal(data);
    } catch (GeneralSecurityException failed) {
      throw new IllegalStateException(failed);
    }
    byte[] kept = Arrays.copyOf(nonce, nonce.length + sealed.length);
    System.arraycopy(sealed, 0, kept, nonce.length, sealed.length);
    return Blobs.put(kept, keyring.agent(), keyring.epoch(), Shared.STATE_DIR);
  }

  /**
   * Open a value with the key of its handle's epoch.
   *
   * @param ref The handle.
   * @param keyring The keyring this worker holds.
   * @return The plaintext.
   * @throws ApplicationFailure Of the type {@code NoKey}, not retried: the keyring is another agent's, holds no key of
   *     the handle's epoch, or its key of that epoch does not open the value.
   * @throws Blobs.BlobError The value is not there, or not the one the handle names.
   */
  public static byte[] get(BlobRef ref, Keyring keyring) {
    if (!ref.scope.equals(keyring.agent())) {
      throw noKey("this worker holds no key of agent " + ref.scope + ", only of agent " + keyring.agent());
    }
    byte[] key = keyring.key(ref.keyEpoch);
    String epoch = Keys.epochName(ref.keyEpoch);
    if (key == null) {
      throw noKey("this worker holds no key " + epoch + " of agent " + ref.scope);
    }
    byte[] kept = Blobs.get(ref, Shared.STATE_DIR);
    try {
      byte[] nonce = Arrays.copyOfRange(kept, 0, Math.min(NONCE_BYTES, kept.length));
      Cipher cipher = cipher(Cipher.DECRYPT_MODE, key, nonce);
      cipher.updateAAD(bound(ref.scope, ref.keyEpoch));
      return cipher.doFinal(kept, nonce.length, kept.length - nonce.length);
    } catch (AEADBadTagException wrongKey) {
      throw noKey("the key " + epoch + " of agent " + ref.scope + " here does not open it");
    } catch (GeneralSecurityException failed) {
      throw new IllegalStateException(failed);
    }
  }

  /**
   * Make the failure for a handle that no key here opens: of the type {@code NoKey}, and not retried.
   *
   * @param message What is missing.
   * @return The failure, to throw.
   */
  public static ApplicationFailure noKey(String message) {
    return ApplicationFailure.newNonRetryableFailure(message, NO_KEY);
  }

  /** Make the cipher for one value. */
  private static Cipher cipher(int mode, byte[] key, byte[] nonce) throws GeneralSecurityException {
    Cipher cipher = Cipher.getInstance(CIPHER);
    cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(TAG_BITS, nonce));
    return cipher;
  }
}
