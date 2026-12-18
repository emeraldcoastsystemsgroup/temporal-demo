/**
 * Two things Python does with numbers that JavaScript does another way: adding a list, and writing three digits.
 *
 * The workflow in TypeScript has to say the same numbers and the same words as the one in Python. Where the two
 * languages differ, Python's way is written out here.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */

/**
 * Add numbers as Python's `sum` adds them, so that an average comes out the same in both languages to the last bit.
 *
 * Since Python 3.12 `sum` keeps what each addition rounds away and adds it at the end. A plain loop does not, and
 * for about one list of three numbers in five its last bit is another.
 *
 * @param numbers The numbers.
 * @returns Their sum.
 */
export function total(numbers: number[]): number {
  let sum = 0;
  let lost = 0;
  for (const one of numbers) {
    const next = sum + one;
    lost += Math.abs(sum) >= Math.abs(one) ? sum - next + one : one - next + sum;
    sum = next;
  }
  return lost !== 0 && Number.isFinite(lost) ? sum + lost : sum;
}

/**
 * Write a number with three digits that count, as Python's `:.3g` writes it: 40.5, 5.89, 1.23e+03.
 *
 * JavaScript's own `toPrecision` writes 1230 for the last, and rounds a number that lies exactly between two texts
 * up, where Python rounds it to the even digit. So the digits are rounded here, from the number's exact value.
 *
 * @param value The number.
 * @returns Its text.
 */
export function threeDigits(value: number): string {
  if (!Number.isFinite(value)) return Number.isNaN(value) ? "nan" : value > 0 ? "inf" : "-inf";
  if (value === 0) return "0";
  // A number that lies exactly between two texts of three digits has few digits, so a hundred show it exactly.
  const [written, power] = Math.abs(value).toExponential(99).split("e");
  const exact = written.replace(".", "");
  let kept = Number(exact.slice(0, 3));
  let exponent = Number(power);
  const rest = exact.slice(3);
  const half = `5${"0".repeat(rest.length - 1)}`;
  if (rest > half || (rest === half && kept % 2 === 1)) kept += 1;
  if (kept === 1000) {
    kept = 100;
    exponent += 1;
  }
  const sign = value < 0 ? "-" : "";
  if (exponent < -4 || exponent >= 3) {
    const digits = String(kept / 100);
    return `${sign}${digits}e${exponent < 0 ? "-" : "+"}${String(Math.abs(exponent)).padStart(2, "0")}`;
  }
  return `${sign}${Number(`${kept}e${exponent - 2}`)}`;
}
