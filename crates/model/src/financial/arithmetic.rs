// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use anyhow::Context;
use ruint::aliases::U512;
use rust_decimal::Decimal;

fn gcd(mut left: u128, mut right: u128) -> u128 {
    while right != 0 {
        (left, right) = (right, left % right);
    }
    left
}

fn power(scale: u32) -> anyhow::Result<u128> {
    10_u128.checked_pow(scale).context("decimal scale overflow")
}

fn signed(value: u128, negative: bool) -> anyhow::Result<i128> {
    if negative && value == (1_u128 << 127) {
        return Ok(i128::MIN);
    }
    let value = i128::try_from(value)?;
    Ok(if negative { -value } else { value })
}

// Cancel before multiplying; Decimal multiplication/division can round silently.
// Bounded u128 overflow is an explicit refusal, never an approximation.
fn reduce(top: &mut [u128], bottom: &mut [u128]) {
    for n in top {
        for d in &mut *bottom {
            let factor = gcd(*n, *d);
            *n /= factor;
            *d /= factor;
        }
    }
}

fn multiply(values: &[u128]) -> anyhow::Result<u128> {
    values.iter().try_fold(1_u128, |acc, value| {
        acc.checked_mul(*value).context("exact arithmetic overflow")
    })
}

pub(super) fn scaled(
    numerator: &[Decimal],
    denominator: &[Decimal],
    scale: u32,
) -> anyhow::Result<i128> {
    anyhow::ensure!(denominator.iter().all(|d| !d.is_zero()), "zero denominator");
    if numerator.iter().any(Decimal::is_zero) {
        return Ok(0);
    }

    let mut negative = false;
    let mut top = vec![power(scale)?];
    let mut bottom = Vec::new();

    for n in numerator {
        negative ^= n.is_sign_negative();
        top.push(n.mantissa().unsigned_abs());
        bottom.push(power(n.scale())?);
    }

    for d in denominator {
        negative ^= d.is_sign_negative();
        top.push(power(d.scale())?);
        bottom.push(d.mantissa().unsigned_abs());
    }
    reduce(&mut top, &mut bottom);
    anyhow::ensure!(
        bottom.iter().all(|d| *d == 1),
        "result requires explicit rounding"
    );
    signed(multiply(&top)?, negative)
}

// Exact positive rational quotient and remainder. The remainder/total
// fraction is the share of the original basis represented by discarded units.
pub(super) fn split_unit_parts(
    quantity: Decimal,
    numerator: u64,
    denominator: u64,
    increment: Decimal,
) -> anyhow::Result<(u128, u128, u128)> {
    anyhow::ensure!(
        quantity > Decimal::ZERO && numerator > 0 && denominator > 0 && increment > Decimal::ZERO,
        "invalid split unit factors"
    );
    let mut top = [
        quantity.mantissa().unsigned_abs(),
        u128::from(numerator),
        power(increment.scale())?,
    ];
    let mut bottom = [
        power(quantity.scale())?,
        u128::from(denominator),
        increment.mantissa().unsigned_abs(),
    ];
    reduce(&mut top, &mut bottom);
    let n = multiply(&top)?;
    let d = multiply(&bottom)?;
    Ok((n / d, n % d, n))
}

// Conservative rounding for collateral only: exact integer factor
// cancellation, then floor in the declared cash precision.
pub(super) fn scaled_floor_nonnegative(numerator: &[Decimal], scale: u32) -> anyhow::Result<i128> {
    anyhow::ensure!(
        numerator.iter().all(|d| *d >= Decimal::ZERO),
        "negative collateral factor"
    );

    if numerator.iter().any(Decimal::is_zero) {
        return Ok(0);
    }
    let mut top = vec![power(scale)?];
    let mut bottom = Vec::new();

    for n in numerator {
        top.push(n.mantissa().unsigned_abs());
        bottom.push(power(n.scale())?);
    }
    reduce(&mut top, &mut bottom);
    signed(multiply(&top)? / multiply(&bottom)?, false)
}

// Allocate an existing integer basis by a fraction with ties-to-even. The
// caller subtracts the returned allocation and the final close consumes the
// remaining basis. No Decimal context or floating-point operations are used.
pub(super) fn allocate(nanos: i128, part: Decimal, whole: Decimal) -> anyhow::Result<i128> {
    anyhow::ensure!(
        whole > Decimal::ZERO && part >= Decimal::ZERO && part <= whole,
        "invalid basis allocation fraction"
    );

    if part == whole {
        return Ok(nanos);
    }

    if part.is_zero() || nanos == 0 {
        return Ok(0);
    }

    // Reduce the decimal ratio independently of the monetary basis. When
    // both factors fit u128, bounded_mul_div can allocate even if multiplying
    // the monetary basis by the numerator would overflow.
    let mut ratio_top = [part.mantissa().unsigned_abs(), power(whole.scale())?];
    let mut ratio_bottom = [whole.mantissa().unsigned_abs(), power(part.scale())?];
    reduce(&mut ratio_top, &mut ratio_bottom);
    if let (Ok(n), Ok(d)) = (multiply(&ratio_top), multiply(&ratio_bottom)) {
        return allocate_ratio(nanos, n, d);
    }

    // Decimal has a 96-bit mantissa and at most 28 decimal places.
    // The full numerator needs at most 128 + 96 + 94 = 318 bits,
    // and the denominator at most 190. Fixed-width U512 therefore
    // covers every valid Decimal ratio without heap allocation or rounding
    // until the final integer quotient. ruint is already a model dependency.
    let n = U512::from(nanos.unsigned_abs()) * U512::from(ratio_top[0]) * U512::from(ratio_top[1]);
    let d = U512::from(ratio_bottom[0]) * U512::from(ratio_bottom[1]);
    let quotient = (n / d).to::<u128>(); // part < whole bounds the quotient
    let remainder = n % d;
    let round_up = remainder > d - remainder || (remainder == d - remainder && quotient % 2 == 1);
    let result = quotient
        .checked_add(u128::from(round_up))
        .context("basis overflow")?;
    signed(result, nanos < 0)
}

// Rescale existing signed monetary basis with exact rational factors.
pub(super) fn rescale(
    nanos: i128,
    numerator: &[Decimal],
    denominator: &[Decimal],
) -> anyhow::Result<i128> {
    anyhow::ensure!(denominator.iter().all(|d| !d.is_zero()), "zero denominator");
    if nanos == 0 || numerator.iter().any(Decimal::is_zero) {
        return Ok(0);
    }
    let mut negative = nanos < 0;
    let mut top = vec![nanos.unsigned_abs()];
    let mut bottom = Vec::new();

    for n in numerator {
        negative ^= n.is_sign_negative();
        top.push(n.mantissa().unsigned_abs());
        bottom.push(power(n.scale())?);
    }

    for d in denominator {
        negative ^= d.is_sign_negative();
        top.push(power(d.scale())?);
        bottom.push(d.mantissa().unsigned_abs());
    }
    reduce(&mut top, &mut bottom);
    anyhow::ensure!(
        bottom.iter().all(|d| *d == 1),
        "basis conversion requires explicit rounding"
    );
    signed(multiply(&top)?, negative)
}

// Decimal checked_add can rescale; prove that the result is exact.
pub(super) fn quantity_add(left: Decimal, right: Decimal) -> anyhow::Result<Decimal> {
    let scale = left.scale().max(right.scale());
    let expected = scaled(&[left], &[], scale)?
        .checked_add(scaled(&[right], &[], scale)?)
        .context("quantity overflow")?;
    let result = left.checked_add(right).context("quantity overflow")?;
    anyhow::ensure!(
        scaled(&[result], &[], scale)? == expected,
        "inexact quantity addition"
    );
    Ok(result)
}

// Check decimal multiplication against its exact scaled integer representation.
pub(super) fn quantity_mul(left: Decimal, right: Decimal) -> anyhow::Result<Decimal> {
    let result = left
        .checked_mul(right)
        .context("quantity multiplication overflow")?;
    // Rescaling to the result's precision rejects a rounded product.
    anyhow::ensure!(
        scaled(&[left, right], &[], result.scale())? == result.mantissa(),
        "inexact quantity multiplication"
    );
    Ok(result)
}

// Compute value * part / whole without a wider intermediate. The caller
// guarantees 0 < part < whole. Every prefix quotient is bounded by the
// corresponding prefix of value, and the remainder is always below whole.
fn bounded_mul_div(value: u128, part: u128, whole: u128) -> (u128, u128) {
    if let Some(product) = value.checked_mul(part) {
        return (product / whole, product % whole);
    }

    let mut quotient = 0_u128;
    let mut remainder = 0_u128;

    for bit in (0..value.bit_width()).rev() {
        quotient *= 2;
        // Double the remainder modulo whole without overflowing.
        if remainder >= whole - remainder {
            remainder -= whole - remainder;
            quotient += 1;
        } else {
            remainder *= 2;
        }
        // Include the next bit's contribution, again without overflow.
        if (value >> bit) & 1 != 0 {
            if remainder >= whole - part {
                remainder -= whole - part;
                quotient += 1;
            } else {
                remainder += part;
            }
        }
    }
    (quotient, remainder)
}

// Exact cumulative basis allocation for full i128 nanounit payment ratios.
pub(super) fn allocate_ratio(nanos: i128, part: u128, whole: u128) -> anyhow::Result<i128> {
    anyhow::ensure!(whole > 0 && part <= whole, "invalid payment fraction");
    if part == whole {
        return Ok(nanos);
    }

    if part == 0 || nanos == 0 {
        return Ok(0);
    }
    let (quotient, remainder) = bounded_mul_div(nanos.unsigned_abs(), part, whole);
    let round_up =
        remainder > whole - remainder || (remainder == whole - remainder && quotient % 2 == 1);
    signed(
        quotient
            .checked_add(u128::from(round_up))
            .context("basis overflow")?,
        nanos < 0,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn exact_money_rejects_subnano_and_nonterminating_values() {
        assert_eq!(
            scaled(&[Decimal::new(156_552, 4)], &[], 9).unwrap(),
            15_655_200_000
        );
        assert!(scaled(&[Decimal::ONE], &[Decimal::from(3)], 9).is_err());
        assert!(scaled(&[Decimal::new(1, 10)], &[], 9).is_err());
        assert_eq!(
            scaled(&[Decimal::from(3)], &[Decimal::from(3)], 9).unwrap(),
            1_000_000_000
        );
    }

    #[rstest::rstest]
    fn payment_ratio_handles_full_width_without_intermediate_overflow() {
        let whole = u128::MAX;
        assert_eq!(
            allocate_ratio(i128::MAX, whole - 1, whole).unwrap(),
            i128::MAX
        );
        assert_eq!(
            allocate_ratio(i128::MIN, whole - 1, whole).unwrap(),
            i128::MIN + 1
        );
        assert_eq!(
            allocate_ratio(i128::MAX, whole - 2, whole).unwrap(),
            i128::MAX - 1
        );
        assert_eq!(allocate_ratio(i128::MIN, whole, whole).unwrap(), i128::MIN);
        assert_eq!(allocate_ratio(1, 1, 2).unwrap(), 0);
        assert_eq!(allocate_ratio(-3, 1, 2).unwrap(), -2);
        assert!(allocate_ratio(1, 2, 1).is_err());
        assert!(allocate_ratio(1, 0, 0).is_err());

        // The intermediate product exceeds u128, but the result is exact.
        let (q, rem) = bounded_mul_div(whole - 1, whole - 1, whole);
        assert_eq!((q, rem), (whole - 2, 1));
    }

    #[rstest::rstest]
    fn decimal_basis_allocation_covers_wide_ratios() {
        let part = Decimal::from_parts(u32::MAX - 2, u32::MAX, u32::MAX, false, 28);
        let whole = Decimal::MAX;
        assert_eq!(
            allocate(i128::MAX, part, whole).unwrap(),
            17_014_118_346_i128
        );
        assert_eq!(
            allocate(i128::MIN, part, whole).unwrap(),
            -17_014_118_346_i128
        );
        assert_eq!(allocate(i128::MAX, Decimal::new(1, 28), whole).unwrap(), 0);
        let basis = i128::MIN;
        let paid = allocate(basis, part, whole).unwrap();
        let residual = basis.checked_sub(paid).unwrap();
        assert_eq!(paid.checked_add(residual).unwrap(), basis);
    }

    #[rstest::rstest]
    fn decimal_basis_allocation_avoids_intermediate_overflow() {
        let part = Decimal::new(3, 1);
        let whole = Decimal::new(7, 1);
        let max_allocation = (i128::MAX / 7) * 3;
        let min_allocation = (i128::MIN / 7) * 3 - 1;
        assert_eq!(allocate(i128::MAX, part, whole).unwrap(), max_allocation);
        assert_eq!(allocate(i128::MIN, part, whole).unwrap(), min_allocation);
        assert_eq!(
            allocate(i128::MAX, Decimal::new(30, 2), whole).unwrap(),
            max_allocation
        );
        assert_eq!(
            allocate(5, Decimal::new(1, 1), Decimal::new(20, 2)).unwrap(),
            2
        );
        assert_eq!(
            allocate(7, Decimal::new(1, 1), Decimal::new(20, 2)).unwrap(),
            4
        );

        let basis = i128::MAX;
        let allocated = allocate(basis, part, whole).unwrap();
        let remaining = basis.checked_sub(allocated).unwrap();
        let final_close = allocate(remaining, Decimal::new(4, 1), Decimal::new(4, 1)).unwrap();
        assert_eq!(allocated.checked_add(final_close).unwrap(), basis);
    }

    #[rstest::rstest]
    fn allocation_is_signed_ties_to_even_and_consumes_residual() {
        let two = Decimal::from(2);
        assert_eq!(allocate(1, Decimal::ONE, two).unwrap(), 0);
        assert_eq!(allocate(3, Decimal::ONE, two).unwrap(), 2);
        assert_eq!(allocate(-3, Decimal::ONE, two).unwrap(), -2);
        assert_eq!(allocate(i128::MIN, two, two).unwrap(), i128::MIN);
        assert!(allocate(1, two, Decimal::ONE).is_err());
    }
}
