/*
 * Numbers written and added as Python writes and adds them, so a line or a result reads the same in both languages.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.util.Locale;

/** Python's ways to write a number and to add a list of them. */
public final class Numbers {
  private Numbers() {}

  /**
   * Write an amount as Python's {@code f"{amount:,.2f}"} does: {@code 1,234.50}.
   *
   * <p>A number that lies exactly between two cents goes to the even one, as in Python. {@code String.format} goes up.
   *
   * @param amount The amount.
   * @return Its text, with commas between the thousands and two digits after the point.
   */
  public static String money(double amount) {
    return fixed(amount, 2, true);
  }

  /**
   * Write a number as Python's {@code f"{value:.{digits}f}"} does, or {@code f"{value:,.{digits}f}"} with commas.
   *
   * @param value The number.
   * @param digits How many digits come after the point.
   * @param commas Whether commas come between the thousands.
   * @return Its text.
   */
  public static String fixed(double value, int digits, boolean commas) {
    if (Double.isNaN(value)) {
      return "nan";
    }
    if (Double.isInfinite(value)) {
      return value > 0 ? "inf" : "-inf";
    }
    StringBuilder pattern = new StringBuilder(commas ? "#,##0" : "0");
    for (int digit = 0; digit < digits; digit++) {
      pattern.append(digit == 0 ? ".0" : "0");
    }
    DecimalFormat format = new DecimalFormat(pattern.toString(), DecimalFormatSymbols.getInstance(Locale.ROOT));
    // The double's exact value, so that only a true tie is a tie.
    String text = format.format(new BigDecimal(value).setScale(digits, RoundingMode.HALF_EVEN));
    boolean negative = Double.doubleToRawLongBits(value) < 0;
    return negative && !text.startsWith("-") ? "-" + text : text;
  }

  /**
   * Write a number as Python's {@code f"{value:g}"} does: six digits that count, and no zeros at the end.
   *
   * @param value The number.
   * @return Its text: {@code 30} for 30.0, {@code 2.5} for 2.5.
   */
  public static String general(double value) {
    return significant(value, 6);
  }

  /**
   * Write a number as Python's {@code f"{value:.{digits}g}"} does.
   *
   * @param value The number.
   * @param digits How many digits count.
   * @return Its text, with an exponent when Python writes one.
   */
  public static String significant(double value, int digits) {
    if (Double.isNaN(value)) {
      return "nan";
    }
    if (Double.isInfinite(value)) {
      return value > 0 ? "inf" : "-inf";
    }
    String sign = Double.doubleToRawLongBits(value) < 0 ? "-" : "";
    if (value == 0) {
      return sign + "0";
    }
    BigDecimal rounded = new BigDecimal(Math.abs(value)).round(new MathContext(digits, RoundingMode.HALF_EVEN));
    int exponent = rounded.precision() - rounded.scale() - 1;
    if (exponent < -4 || exponent >= digits) {
      String mantissa = rounded.movePointLeft(exponent).stripTrailingZeros().toPlainString();
      String size = (exponent < 0 ? "-" : "+") + (Math.abs(exponent) < 10 ? "0" : "") + Math.abs(exponent);
      return sign + mantissa + "e" + size;
    }
    BigDecimal plain = rounded.stripTrailingZeros();
    return sign + (plain.scale() < 0 ? plain.setScale(0) : plain).toPlainString();
  }

  /**
   * Write a number as Python's {@code repr} and {@code str} do, which is how an f-string writes one that has no format.
   *
   * @param value The number.
   * @return Its shortest text that reads back as the same number: {@code 50.0}, {@code 0.1}, {@code 1e+22}.
   */
  public static String repr(double value) {
    if (Double.isNaN(value)) {
      return "nan";
    }
    if (Double.isInfinite(value)) {
      return value > 0 ? "inf" : "-inf";
    }
    String sign = Double.doubleToRawLongBits(value) < 0 ? "-" : "";
    if (value == 0) {
      return sign + "0.0";
    }
    BigDecimal shortest = shortest(Math.abs(value));
    int exponent = shortest.precision() - shortest.scale() - 1;
    if (exponent < -4 || exponent >= 16) {
      String mantissa = shortest.movePointLeft(exponent).stripTrailingZeros().toPlainString();
      String size = (exponent < 0 ? "-" : "+") + (Math.abs(exponent) < 10 ? "0" : "") + Math.abs(exponent);
      return sign + mantissa + "e" + size;
    }
    BigDecimal plain = shortest.stripTrailingZeros();
    return sign + (plain.scale() <= 0 ? plain.setScale(1) : plain).toPlainString();
  }

  /**
   * Find the decimal number with the fewest digits that reads back as {@code value}, and of those the nearest to it.
   *
   * <p>Java 8's own {@code Double.toString} does not always find the shortest one.
   */
  private static BigDecimal shortest(double value) {
    BigDecimal exact = new BigDecimal(value);
    for (int digits = 1; digits < 17; digits++) {
      BigDecimal below = exact.round(new MathContext(digits, RoundingMode.DOWN));
      BigDecimal above = exact.round(new MathContext(digits, RoundingMode.UP));
      boolean belowReads = below.doubleValue() == value;
      boolean aboveReads = above.doubleValue() == value;
      if (belowReads && aboveReads) {
        int nearer = exact.subtract(below).compareTo(above.subtract(exact));
        // Exactly between the two, Python takes the one that ends in an even digit.
        boolean takeBelow = nearer < 0 || (nearer == 0 && !below.unscaledValue().testBit(0));
        return takeBelow ? below : above;
      }
      if (belowReads || aboveReads) {
        return belowReads ? below : above;
      }
    }
    return exact.round(new MathContext(17, RoundingMode.HALF_EVEN));
  }

  /**
   * Add numbers as Python's {@code sum()} does from version 3.12: it keeps what each addition rounds away, and adds
   * that
   * at the end. A plain loop differs from it in the last digit for about one list in five.
   *
   * @param values The numbers.
   * @return Their sum.
   */
  public static double total(double... values) {
    double sum = 0.0;
    double lost = 0.0;
    for (double value : values) {
      double next = sum + value;
      lost += Math.abs(sum) >= Math.abs(value) ? (sum - next) + value : (value - next) + sum;
      sum = next;
    }
    // As Python does: what was lost is not added when it is nothing, which would turn -0.0 into 0.0, or when it is
    // not a number, which would turn an infinite sum into one.
    return lost != 0 && !Double.isNaN(lost) && !Double.isInfinite(lost) ? sum + lost : sum;
  }
}
