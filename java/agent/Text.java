/*
 * Text handled the way Python handles it, so that what a step writes reads the same in both languages.
 *
 * The agent's steps in Python cut texts by characters, trim them with `str.strip()`, turn values into text with
 * `str()` and write JSON with `json.dumps`. A step's result is compared as text, so each of these is written here
 * to give Python's result: `first` and `last` for a slice, `strip` and `words`, `str`, and `parse` and `dumps` for
 * JSON.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Numbers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Python's ways with text and with JSON. */
public final class Text {
  /**
   * Reads JSON as Python's {@code json.loads} does: nothing may follow the value, and {@code NaN} and {@code Infinity}
   * are numbers.
   */
  private static final ObjectMapper READER =
      JsonMapper.builder()
          .enable(JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .build();

  /** Puts texts in the order Python sorts them in: by character, where Java compares halves of rare characters. */
  private static final Comparator<String> BY_CHARACTER =
      (one, other) -> {
        int at = 0;
        int there = 0;
        while (at < one.length() && there < other.length()) {
          int left = one.codePointAt(at);
          int right = other.codePointAt(there);
          if (left != right) {
            return Integer.compare(left, right);
          }
          at += Character.charCount(left);
          there += Character.charCount(right);
        }
        return Integer.compare(one.length() - at, other.length() - there);
      };

  private Text() {}

  /** JSON that cannot be read. Python raises a {@code ValueError} for it. */
  public static final class NotJson extends RuntimeException {
    private static final long serialVersionUID = 1L;

    NotJson(String message) {
      super(message);
    }
  }

  /**
   * Say whether Python's {@code str.isspace()} is true for a character. It is for more than Java's own test: a space
   * that does not break a line counts too.
   *
   * @param character The character.
   * @return True for white space.
   */
  public static boolean isSpace(int character) {
    return (character >= 0x09 && character <= 0x0d)
        || (character >= 0x1c && character <= 0x20)
        || character == 0x85
        || character == 0xa0
        || character == 0x1680
        || (character >= 0x2000 && character <= 0x200a)
        || character == 0x2028
        || character == 0x2029
        || character == 0x202f
        || character == 0x205f
        || character == 0x3000;
  }

  /**
   * Take the white space off both ends of a text, as Python's {@code str.strip()} does.
   *
   * @param text The text.
   * @return The text without it.
   */
  public static String strip(String text) {
    int from = 0;
    int to = text.length();
    while (from < to && isSpace(text.charAt(from))) {
      from += 1;
    }
    while (to > from && isSpace(text.charAt(to - 1))) {
      to -= 1;
    }
    return text.substring(from, to);
  }

  /**
   * Cut a text into its words, as Python's {@code str.split()} does.
   *
   * @param text The text.
   * @return The parts between the white space, none of them empty.
   */
  public static List<String> words(String text) {
    List<String> words = new ArrayList<>();
    int from = -1;
    for (int at = 0; at <= text.length(); at++) {
      boolean space = at == text.length() || isSpace(text.charAt(at));
      if (space && from >= 0) {
        words.add(text.substring(from, at));
        from = -1;
      } else if (!space && from < 0) {
        from = at;
      }
    }
    return words;
  }

  /**
   * Keep the first characters of a text, as Python's {@code text[:most]} does. A character that Java keeps in two
   * halves counts once.
   *
   * @param text The text.
   * @param most How many characters to keep.
   * @return The text, or its beginning.
   */
  public static String first(String text, int most) {
    if (text.length() <= most) {
      return text;
    }
    return text.codePointCount(0, text.length()) <= most ? text : text.substring(0, text.offsetByCodePoints(0, most));
  }

  /**
   * Keep the last characters of a text, as Python's {@code text[-most:]} does.
   *
   * @param text The text.
   * @param most How many characters to keep.
   * @return The text, or its end.
   */
  public static String last(String text, int most) {
    if (text.length() <= most) {
      return text;
    }
    int count = text.codePointCount(0, text.length());
    return count <= most ? text : text.substring(text.offsetByCodePoints(0, count - most));
  }

  /**
   * Say whether Python takes a value for true in an {@code if} or an {@code or}: not nothing, not zero, not empty.
   *
   * @param value A value read from JSON.
   * @return True when Python would.
   */
  public static boolean truthy(Object value) {
    if (value == null) {
      return false;
    }
    if (value instanceof Boolean) {
      return (Boolean) value;
    }
    if (value instanceof Number) {
      return ((Number) value).doubleValue() != 0;
    }
    if (value instanceof String) {
      return !((String) value).isEmpty();
    }
    if (value instanceof List) {
      return !((List<?>) value).isEmpty();
    }
    return !(value instanceof Map) || !((Map<?, ?>) value).isEmpty();
  }

  /**
   * Read JSON as Python's {@code json.loads} does.
   *
   * @param text The JSON.
   * @return A map that keeps the order of its names, a list, a text, a number, a truth value or null.
   * @throws NotJson The text is not JSON.
   */
  public static Object parse(String text) {
    try {
      return READER.readValue(text, Object.class);
    } catch (JsonProcessingException wrong) {
      throw new NotJson(wrong.getOriginalMessage());
    }
  }

  /**
   * See a value read from JSON as an object. Anything else is an empty one.
   *
   * @param value The value.
   * @return The object, by its names.
   */
  @SuppressWarnings("unchecked")
  public static Map<String, Object> map(Object value) {
    return value instanceof Map ? (Map<String, Object>) value : new LinkedHashMap<>();
  }

  /**
   * See a value read from JSON as a list. Anything else is an empty one.
   *
   * @param value The value.
   * @return The list.
   */
  @SuppressWarnings("unchecked")
  public static List<Object> list(Object value) {
    return value instanceof List ? (List<Object>) value : new ArrayList<>();
  }

  /**
   * Write a value as Python's {@code str()} does: a text as it is, and anything else as Python shows it.
   *
   * @param value A value read from JSON.
   * @return Its text: {@code None}, {@code True}, {@code 1.5}, {@code ['a', 1]}, {@code {'a': 1}}.
   */
  public static String str(Object value) {
    return value instanceof String ? (String) value : repr(value);
  }

  /**
   * Write a value as Python's {@code repr()} does.
   *
   * @param value A value read from JSON.
   * @return Its text: {@code None}, {@code 'a text'}, {@code [1, 2.5]}.
   */
  public static String repr(Object value) {
    if (value == null) {
      return "None";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof String) {
      return quoted((String) value);
    }
    if (value instanceof Double || value instanceof Float || value instanceof BigDecimal) {
      return Numbers.repr(((Number) value).doubleValue());
    }
    if (value instanceof List) {
      List<String> parts = new ArrayList<>();
      for (Object part : (List<?>) value) {
        parts.add(repr(part));
      }
      return "[" + String.join(", ", parts) + "]";
    }
    if (value instanceof Map) {
      List<String> parts = new ArrayList<>();
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        parts.add(repr(entry.getKey()) + ": " + repr(entry.getValue()));
      }
      return "{" + String.join(", ", parts) + "}";
    }
    return String.valueOf(value);
  }

  /**
   * Write a text in quotes as Python shows one: in single quotes, unless it holds one and no double quote.
   *
   * <p>Python writes a character it cannot print as a number. Which ones those are is decided here by this Java's
   * own table of characters, where a character that the table does not know yet is taken for one that prints.
   */
  private static String quoted(String text) {
    char quote = text.indexOf('\'') >= 0 && text.indexOf('"') < 0 ? '"' : '\'';
    StringBuilder made = new StringBuilder().append(quote);
    for (int at = 0; at < text.length(); ) {
      int character = text.codePointAt(at);
      at += Character.charCount(character);
      if (character == quote || character == '\\') {
        made.append('\\').appendCodePoint(character);
      } else if (character == '\t') {
        made.append("\\t");
      } else if (character == '\n') {
        made.append("\\n");
      } else if (character == '\r') {
        made.append("\\r");
      } else if (character < 0x20 || character == 0x7f) {
        made.append(String.format("\\x%02x", character));
      } else if (character < 0x7f || prints(character)) {
        made.appendCodePoint(character);
      } else if (character < 0x100) {
        made.append(String.format("\\x%02x", character));
      } else if (character < 0x10000) {
        made.append(String.format("\\u%04x", character));
      } else {
        made.append(String.format("\\U%08x", character));
      }
    }
    return made.append(quote).toString();
  }

  private static boolean prints(int character) {
    switch (Character.getType(character)) {
      case Character.CONTROL:
      case Character.FORMAT:
      case Character.SURROGATE:
      case Character.PRIVATE_USE:
      case Character.LINE_SEPARATOR:
      case Character.PARAGRAPH_SEPARATOR:
      case Character.SPACE_SEPARATOR:
        return false;
      default:
        return true;
    }
  }

  /**
   * Write a value as JSON the way Python's {@code json.dumps(value)} does: {@code , } and {@code : } between the parts,
   * and every character outside ASCII as {@code \\uXXXX}.
   *
   * @param value A value read from JSON, or made of maps, lists, texts, numbers and truth values.
   * @param sorted Whether an object's names are put in order, as {@code sort_keys=True} does.
   * @return The JSON.
   */
  public static String dumps(Object value, boolean sorted) {
    return dumps(value, sorted, true);
  }

  /**
   * Write a value as JSON the way Python's {@code json.dumps(value, ensure_ascii=ascii)} does.
   *
   * @param value A value read from JSON, or made of maps, lists, texts, numbers and truth values.
   * @param sorted Whether an object's names are put in order, as {@code sort_keys=True} does.
   * @param ascii Whether every character outside ASCII is written as {@code \\uXXXX}. Without it, only the
   *     characters that JSON does not take as they are.
   * @return The JSON.
   */
  public static String dumps(Object value, boolean sorted, boolean ascii) {
    StringBuilder made = new StringBuilder();
    write(value, sorted, ascii, made);
    return made.toString();
  }

  private static void write(Object value, boolean sorted, boolean ascii, StringBuilder made) {
    if (value == null) {
      made.append("null");
    } else if (value instanceof Boolean) {
      made.append((Boolean) value ? "true" : "false");
    } else if (value instanceof String) {
      string((String) value, ascii, made);
    } else if (value instanceof Double || value instanceof Float || value instanceof BigDecimal) {
      double number = ((Number) value).doubleValue();
      made.append(
          Double.isNaN(number) ? "NaN" : Double.isInfinite(number) ? (number > 0 ? "Infinity" : "-Infinity")
              : Numbers.repr(number));
    } else if (value instanceof Number) {
      made.append(value);
    } else if (value instanceof List) {
      made.append('[');
      String between = "";
      for (Object part : (List<?>) value) {
        made.append(between);
        write(part, sorted, ascii, made);
        between = ", ";
      }
      made.append(']');
    } else if (value instanceof Map) {
      Map<String, Object> object = map(value);
      List<String> names = new ArrayList<>(object.keySet());
      if (sorted) {
        Collections.sort(names, BY_CHARACTER);
      }
      made.append('{');
      String between = "";
      for (String name : names) {
        made.append(between);
        string(name, ascii, made);
        made.append(": ");
        write(object.get(name), sorted, ascii, made);
        between = ", ";
      }
      made.append('}');
    } else {
      string(String.valueOf(value), ascii, made);
    }
  }

  private static void string(String text, boolean ascii, StringBuilder made) {
    made.append('"');
    for (int at = 0; at < text.length(); at++) {
      char character = text.charAt(at);
      if (character == '"' || character == '\\') {
        made.append('\\').append(character);
      } else if (character == '\n') {
        made.append("\\n");
      } else if (character == '\r') {
        made.append("\\r");
      } else if (character == '\t') {
        made.append("\\t");
      } else if (character == '\b') {
        made.append("\\b");
      } else if (character == '\f') {
        made.append("\\f");
      } else if (character < 0x20 || (ascii && character > 0x7e)) {
        made.append(String.format("\\u%04x", (int) character));
      } else {
        made.append(character);
      }
    }
    made.append('"');
  }
}
