//! TradingView Pine Script `ta.*` 严格因果技术指标库（零未来函数、零外部 I/O）。
//! 所有序列长度与输入 K线切片严格相等，预热期位置严格返回 `f64::NAN`（Fail-Closed）。

use rust_decimal::prelude::ToPrimitive;

use super::models::OhlcvCandle;

/// 将 `OhlcvCandle` 切片拆解为连续 `f64` OHLCV 向量以便高吞吐预计算指标序列。
pub(crate) struct CandleSeries {
    pub(crate) high: Vec<f64>,
    pub(crate) low: Vec<f64>,
    pub(crate) close: Vec<f64>,
    pub(crate) volume: Vec<f64>,
}

impl CandleSeries {
    /// 从精确 `Decimal` K 线构造指标计算序列。
    pub(crate) fn from_candles(candles: &[OhlcvCandle]) -> Self {
        let n = candles.len();
        let mut high = Vec::with_capacity(n);
        let mut low = Vec::with_capacity(n);
        let mut close = Vec::with_capacity(n);
        let mut volume = Vec::with_capacity(n);
        for c in candles {
            high.push(c.high.to_f64().unwrap_or(f64::NAN));
            low.push(c.low.to_f64().unwrap_or(f64::NAN));
            close.push(c.close.to_f64().unwrap_or(f64::NAN));
            volume.push(c.volume_base.to_f64().unwrap_or(f64::NAN));
        }
        Self {
            high,
            low,
            close,
            volume,
        }
    }
}

/// 简单移动平均（对齐 Pine `ta.sma`，跳过前置 `NAN` 预热区间）。
pub(crate) fn sma(values: &[f64], period: usize) -> Vec<f64> {
    let n = values.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    for i in (period - 1)..n {
        let win = &values[(i + 1 - period)..=i];
        if win.iter().any(|v| !v.is_finite()) {
            continue;
        }
        out[i] = win.iter().sum::<f64>() / period as f64;
    }
    out
}

/// 指数移动平均（对齐 Pine `ta.ema`：`alpha = 2 / (period + 1)`，首个有效值用 `SMA` 播种）。
pub(crate) fn ema(values: &[f64], period: usize) -> Vec<f64> {
    let n = values.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    let alpha = 2.0 / (period as f64 + 1.0);
    let mut prev = f64::NAN;
    let mut seed_sum = 0.0;
    let mut seed_count = 0usize;
    for i in 0..n {
        let v = values[i];
        if !v.is_finite() {
            continue;
        }
        if prev.is_nan() {
            seed_sum += v;
            seed_count += 1;
            if seed_count == period {
                prev = seed_sum / period as f64;
                out[i] = prev;
            }
        } else {
            prev = alpha * v + (1.0 - alpha) * prev;
            out[i] = prev;
        }
    }
    out
}

/// Wilder 平滑移动平均（对齐 Pine `ta.rma`：`alpha = 1 / period`，首个有效值用 `SMA` 播种）。
pub(crate) fn rma(values: &[f64], period: usize) -> Vec<f64> {
    let n = values.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    let alpha = 1.0 / period as f64;
    let mut prev = f64::NAN;
    let mut seed_sum = 0.0;
    let mut seed_count = 0usize;
    for i in 0..n {
        let v = values[i];
        if !v.is_finite() {
            continue;
        }
        if prev.is_nan() {
            seed_sum += v;
            seed_count += 1;
            if seed_count == period {
                prev = seed_sum / period as f64;
                out[i] = prev;
            }
        } else {
            prev = alpha * v + (1.0 - alpha) * prev;
            out[i] = prev;
        }
    }
    out
}

/// 计算真实波幅 `TR` 与 Wilder `ATR`（对齐 Pine `ta.atr(period)`）。
pub(crate) fn atr(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    let mut tr = vec![f64::NAN; n];
    for i in 0..n {
        let h = series.high[i];
        let l = series.low[i];
        if !h.is_finite() || !l.is_finite() {
            continue;
        }
        if i == 0 || !series.close[i - 1].is_finite() {
            tr[i] = (h - l).max(0.0);
        } else {
            let pc = series.close[i - 1];
            tr[i] = (h - l).max((h - pc).abs()).max((l - pc).abs());
        }
    }
    rma(&tr, period)
}

/// 相对强弱指标（对齐 Pine `ta.rsi(close, period)`）。
pub(crate) fn rsi(close: &[f64], period: usize) -> Vec<f64> {
    let n = close.len();
    if n == 0 || period == 0 {
        return vec![f64::NAN; n];
    }
    let mut gains = vec![f64::NAN; n];
    let mut losses = vec![f64::NAN; n];
    for i in 1..n {
        if close[i].is_finite() && close[i - 1].is_finite() {
            let delta = close[i] - close[i - 1];
            gains[i] = delta.max(0.0);
            losses[i] = (-delta).max(0.0);
        }
    }
    let avg_gain = rma(&gains, period);
    let avg_loss = rma(&losses, period);
    let mut out = vec![f64::NAN; n];
    for i in 0..n {
        let g = avg_gain[i];
        let l = avg_loss[i];
        if !g.is_finite() || !l.is_finite() {
            continue;
        }
        if l == 0.0 {
            out[i] = if g == 0.0 { 50.0 } else { 100.0 };
        } else {
            let rs = g / l;
            out[i] = 100.0 - (100.0 / (1.0 + rs));
        }
    }
    out
}

/// 随机 RSI（对齐 TradingView `StochRSI(rsi_len, stoch_len, k_smooth, d_smooth)`）。
pub(crate) fn stoch_rsi(
    close: &[f64],
    rsi_len: usize,
    stoch_len: usize,
    k_smooth: usize,
    d_smooth: usize,
) -> (Vec<f64>, Vec<f64>) {
    let rsi_vals = rsi(close, rsi_len);
    let n = close.len();
    let mut raw = vec![f64::NAN; n];
    if stoch_len > 0 && n >= stoch_len {
        for i in (stoch_len - 1)..n {
            let win = &rsi_vals[(i + 1 - stoch_len)..=i];
            if win.iter().any(|v| !v.is_finite()) {
                continue;
            }
            let min_v = win.iter().copied().fold(f64::INFINITY, f64::min);
            let max_v = win.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            let span = max_v - min_v;
            raw[i] = if span <= 1e-12 {
                50.0
            } else {
                ((rsi_vals[i] - min_v) / span * 100.0).clamp(0.0, 100.0)
            };
        }
    }
    let k = sma(&raw, k_smooth);
    let d = sma(&k, d_smooth);
    (k, d)
}

/// 布林带计算结果（总体标准差 `÷ N`，对齐 Pine `ta.bb`）。
pub(crate) struct BollingerBands {
    pub(crate) mid: Vec<f64>,
    pub(crate) upper: Vec<f64>,
    pub(crate) lower: Vec<f64>,
    pub(crate) width: Vec<f64>,
}

/// 计算布林带中轨、上轨、下轨与标准化带宽 `(upper - lower) / mid`。
pub(crate) fn bollinger_bands(close: &[f64], period: usize, std_mult: f64) -> BollingerBands {
    let n = close.len();
    let mid = sma(close, period);
    let mut upper = vec![f64::NAN; n];
    let mut lower = vec![f64::NAN; n];
    let mut width = vec![f64::NAN; n];
    if period == 0 || n < period {
        return BollingerBands {
            mid,
            upper,
            lower,
            width,
        };
    }
    for i in (period - 1)..n {
        let m = mid[i];
        if !m.is_finite() {
            continue;
        }
        let win = &close[(i + 1 - period)..=i];
        let var = win.iter().map(|v| (v - m) * (v - m)).sum::<f64>() / period as f64;
        let sd = var.max(0.0).sqrt();
        upper[i] = m + std_mult * sd;
        lower[i] = m - std_mult * sd;
        if m.abs() > 1e-12 {
            width[i] = (upper[i] - lower[i]) / m;
        }
    }
    BollingerBands {
        mid,
        upper,
        lower,
        width,
    }
}

/// 肯特纳通道（`EMA(period) ± mult * ATR(period)`）。
pub(crate) fn keltner_channel(
    series: &CandleSeries,
    period: usize,
    mult: f64,
) -> (Vec<f64>, Vec<f64>) {
    let mid = ema(&series.close, period);
    let atr_vals = atr(series, period);
    let n = series.close.len();
    let mut upper = vec![f64::NAN; n];
    let mut lower = vec![f64::NAN; n];
    for i in 0..n {
        if mid[i].is_finite() && atr_vals[i].is_finite() {
            upper[i] = mid[i] + mult * atr_vals[i];
            lower[i] = mid[i] - mult * atr_vals[i];
        }
    }
    (upper, lower)
}

/// 判断索引 `idx` 的数值是否处于过去 `window` 根有效值（含自身）的 `quantile_pct` 低分位以下。
pub(crate) fn is_below_rolling_quantile(
    values: &[f64],
    idx: usize,
    window: usize,
    quantile_pct: f64,
) -> bool {
    if window == 0 || idx + 1 < window || !values[idx].is_finite() {
        return false;
    }
    let slice = &values[(idx + 1 - window)..=idx];
    let mut valid: Vec<f64> = slice.iter().copied().filter(|v| v.is_finite()).collect();
    if valid.len() < window.min(20) {
        return false;
    }
    valid.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let pos = (((valid.len() - 1) as f64) * (quantile_pct / 100.0)).round() as usize;
    values[idx] <= valid[pos.min(valid.len() - 1)]
}

/// 平均趋向指标 `ADX`（对齐 Pine `ta.dmi(period, period)` Wilder 平滑口径）。
pub(crate) fn adx(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    if n < 2 || period == 0 {
        return vec![f64::NAN; n];
    }
    let mut plus_dm = vec![f64::NAN; n];
    let mut minus_dm = vec![f64::NAN; n];
    let mut tr = vec![f64::NAN; n];
    for i in 1..n {
        let up = series.high[i] - series.high[i - 1];
        let down = series.low[i - 1] - series.low[i];
        plus_dm[i] = if up > down && up > 0.0 { up } else { 0.0 };
        minus_dm[i] = if down > up && down > 0.0 { down } else { 0.0 };
        let pc = series.close[i - 1];
        tr[i] = (series.high[i] - series.low[i])
            .max((series.high[i] - pc).abs())
            .max((series.low[i] - pc).abs());
    }
    let s_plus = rma(&plus_dm, period);
    let s_minus = rma(&minus_dm, period);
    let s_tr = rma(&tr, period);
    let mut dx = vec![f64::NAN; n];
    for i in 0..n {
        if !s_tr[i].is_finite() || s_tr[i] <= 1e-12 || !s_plus[i].is_finite() || !s_minus[i].is_finite() {
            continue;
        }
        let pdi = 100.0 * s_plus[i] / s_tr[i];
        let mdi = 100.0 * s_minus[i] / s_tr[i];
        let denom = pdi + mdi;
        dx[i] = if denom <= 1e-12 {
            0.0
        } else {
            100.0 * (pdi - mdi).abs() / denom
        };
    }
    rma(&dx, period)
}

/// Supertrend 指标（对齐 Pine `ta.supertrend(factor, atr_len)`，返回 `(line, trend)` 其中 `+1` 多头、`-1` 空头）。
pub(crate) fn supertrend(
    series: &CandleSeries,
    atr_period: usize,
    multiplier: f64,
) -> (Vec<f64>, Vec<i8>) {
    let n = series.close.len();
    let atr_vals = atr(series, atr_period);
    let mut line = vec![f64::NAN; n];
    let mut trend = vec![0i8; n];
    let mut final_upper = f64::NAN;
    let mut final_lower = f64::NAN;
    let mut prev_trend = 1i8;
    for i in 0..n {
        let a = atr_vals[i];
        if !a.is_finite() || !series.close[i].is_finite() {
            continue;
        }
        let hl2 = 0.5 * (series.high[i] + series.low[i]);
        let basic_upper = hl2 + multiplier * a;
        let basic_lower = hl2 - multiplier * a;
        if final_upper.is_nan() {
            final_upper = basic_upper;
            final_lower = basic_lower;
            prev_trend = 1;
        } else {
            let prev_close = series.close[i - 1];
            final_upper = if basic_upper < final_upper || prev_close > final_upper {
                basic_upper
            } else {
                final_upper
            };
            final_lower = if basic_lower > final_lower || prev_close < final_lower {
                basic_lower
            } else {
                final_lower
            };
            prev_trend = if prev_trend == 1 {
                if series.close[i] < final_lower { -1 } else { 1 }
            } else if series.close[i] > final_upper {
                1
            } else {
                -1
            };
        }
        trend[i] = prev_trend;
        line[i] = if prev_trend == 1 {
            final_lower
        } else {
            final_upper
        };
    }
    (line, trend)
}

/// 严格排除当前 K 线 `t` 的前 `period` 根最高价与最低价（Donchian 通道，零前视偏差）。
pub(crate) fn donchian_prev(series: &CandleSeries, period: usize) -> (Vec<f64>, Vec<f64>) {
    let n = series.close.len();
    let mut hi = vec![f64::NAN; n];
    let mut lo = vec![f64::NAN; n];
    if period == 0 || n <= period {
        return (hi, lo);
    }
    for i in period..n {
        let h_win = &series.high[(i - period)..i];
        let l_win = &series.low[(i - period)..i];
        hi[i] = h_win.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        lo[i] = l_win.iter().copied().fold(f64::INFINITY, f64::min);
    }
    (hi, lo)
}

/// MACD 三线序列 `(macd_line, signal_line, histogram)`。
pub(crate) fn macd_lines(
    close: &[f64],
    fast: usize,
    slow: usize,
    signal: usize,
) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let ef = ema(close, fast);
    let es = ema(close, slow);
    let n = close.len();
    let mut macd_line = vec![f64::NAN; n];
    for i in 0..n {
        if ef[i].is_finite() && es[i].is_finite() {
            macd_line[i] = ef[i] - es[i];
        }
    }
    let sig_line = ema(&macd_line, signal);
    let mut hist = vec![f64::NAN; n];
    for i in 0..n {
        if macd_line[i].is_finite() && sig_line[i].is_finite() {
            hist[i] = macd_line[i] - sig_line[i];
        }
    }
    (macd_line, sig_line, hist)
}

/// MACD 能量柱序列（`EMA(fast) - EMA(slow) - EMA(signal)`）。
pub(crate) fn macd_histogram(close: &[f64], fast: usize, slow: usize, signal: usize) -> Vec<f64> {
    macd_lines(close, fast, slow, signal).2
}

/// 变动率 `ROC(%)`（回看 `lookback` 根）。
pub(crate) fn roc_pct(close: &[f64], lookback: usize) -> Vec<f64> {
    let n = close.len();
    let mut out = vec![f64::NAN; n];
    if lookback == 0 || n <= lookback {
        return out;
    }
    for i in lookback..n {
        let prev = close[i - lookback];
        if prev.is_finite() && prev.abs() > 1e-12 && close[i].is_finite() {
            out[i] = (close[i] - prev) / prev * 100.0;
        }
    }
    out
}

/// 滚动收益率总体标准差（用于动量波动率过滤）。
pub(crate) fn rolling_return_vol(close: &[f64], window: usize) -> Vec<f64> {
    let n = close.len();
    let mut rets = vec![f64::NAN; n];
    for i in 1..n {
        if close[i - 1].is_finite() && close[i - 1].abs() > 1e-12 && close[i].is_finite() {
            rets[i] = (close[i] - close[i - 1]) / close[i - 1];
        }
    }
    let mut out = vec![f64::NAN; n];
    if window == 0 || n <= window {
        return out;
    }
    for i in window..n {
        let win = &rets[(i + 1 - window)..=i];
        if win.iter().any(|v| !v.is_finite()) {
            continue;
        }
        let mean = win.iter().sum::<f64>() / window as f64;
        let var = win.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>() / window as f64;
        out[i] = var.max(0.0).sqrt();
    }
    out
}

/// 严格无未来函数摆动高低点判定：在当前收盘 K 线 `t` 上仅确认 `p = t - k` 是否为其左右各 `k` 根的局部极值。
pub(crate) fn confirmed_pivot_at(values: &[f64], t: usize, k: usize, is_low: bool) -> Option<(usize, f64)> {
    if k == 0 || t < 2 * k || t >= values.len() {
        return None;
    }
    let p = t - k;
    let center = values[p];
    if !center.is_finite() {
        return None;
    }
    for (j, &v) in values.iter().enumerate().take(p + k + 1).skip(p - k) {
        if j == p {
            continue;
        }
        if !v.is_finite() {
            return None;
        }
        if is_low && v < center {
            return None;
        }
        if !is_low && v > center {
            return None;
        }
    }
    Some((p, center))
}
