//! 扩展技术指标库（R4/R5 共 23 个新增正交策略家族专用，严格因果、零未来函数、`NAN` 预热闭合）。

use rust_decimal::prelude::ToPrimitive;

use super::indicators::{atr, sma, CandleSeries};
use super::models::{HourlyFundingSample, OhlcvCandle};

/// 一目均衡表因果序列（`span_a`、`span_b` 已向过去平移 `displacement` 根，严禁读取未来 K 线）。
pub(crate) struct IchimokuLines {
    pub(crate) tenkan: Vec<f64>,
    pub(crate) kijun: Vec<f64>,
    pub(crate) span_a: Vec<f64>,
    pub(crate) span_b: Vec<f64>,
}

/// 计算过去 `period` 根（含自身）高低点均值 `(highest + lowest) / 2`。
fn donchian_mid(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    for i in (period - 1)..n {
        let hi = series.high[(i + 1 - period)..=i]
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let lo = series.low[(i + 1 - period)..=i]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        if hi.is_finite() && lo.is_finite() {
            out[i] = 0.5 * (hi + lo);
        }
    }
    out
}

/// 滚动 `VWAP` 及其标准差上下轨 `(vwap, upper, lower)`。
pub(crate) fn rolling_vwap_bands(
    series: &CandleSeries,
    window: usize,
    band_mult: f64,
) -> (Vec<f64>, Vec<f64>, Vec<f64>) {
    let n = series.close.len();
    let mut vwap = vec![f64::NAN; n];
    let mut upper = vec![f64::NAN; n];
    let mut lower = vec![f64::NAN; n];
    if window == 0 || n < window {
        return (vwap, upper, lower);
    }
    for i in (window - 1)..n {
        let start = i + 1 - window;
        let mut pv_sum = 0.0;
        let mut v_sum = 0.0;
        for j in start..=i {
            let tp = (series.high[j] + series.low[j] + series.close[j]) / 3.0;
            let v = series.volume[j].max(0.0);
            if tp.is_finite() && v.is_finite() {
                pv_sum += tp * v;
                v_sum += v;
            }
        }
        if v_sum <= 1e-12 {
            continue;
        }
        let mean = pv_sum / v_sum;
        let mut var_num = 0.0;
        for j in start..=i {
            let tp = (series.high[j] + series.low[j] + series.close[j]) / 3.0;
            let v = series.volume[j].max(0.0);
            if tp.is_finite() && v.is_finite() {
                var_num += v * (tp - mean) * (tp - mean);
            }
        }
        let sd = (var_num / v_sum).max(0.0).sqrt();
        vwap[i] = mean;
        upper[i] = mean + band_mult * sd;
        lower[i] = mean - band_mult * sd;
    }
    (vwap, upper, lower)
}

/// 严格因果一目均衡表（先行带 `A/B` 在时刻 `t` 取自 `t - displacement` 时刻计算值）。
pub(crate) fn ichimoku(
    series: &CandleSeries,
    tenkan_len: usize,
    kijun_len: usize,
    senkou_b_len: usize,
    displacement: usize,
) -> IchimokuLines {
    let n = series.close.len();
    let tenkan = donchian_mid(series, tenkan_len);
    let kijun = donchian_mid(series, kijun_len);
    let raw_b = donchian_mid(series, senkou_b_len);
    let mut span_a = vec![f64::NAN; n];
    let mut span_b = vec![f64::NAN; n];
    for i in displacement..n {
        let src = i - displacement;
        if tenkan[src].is_finite() && kijun[src].is_finite() {
            span_a[i] = 0.5 * (tenkan[src] + kijun[src]);
        }
        span_b[i] = raw_b[src];
    }
    IchimokuLines {
        tenkan,
        kijun,
        span_a,
        span_b,
    }
}

/// 顺势指标 `CCI`（Lambert 常数 `0.015`）。
pub(crate) fn cci(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    let mut tp = vec![f64::NAN; n];
    for i in 0..n {
        tp[i] = (series.high[i] + series.low[i] + series.close[i]) / 3.0;
    }
    let ma = sma(&tp, period);
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    for i in (period - 1)..n {
        let m = ma[i];
        if !m.is_finite() {
            continue;
        }
        let md = tp[(i + 1 - period)..=i]
            .iter()
            .map(|v| (v - m).abs())
            .sum::<f64>()
            / period as f64;
        if md > 1e-12 {
            out[i] = (tp[i] - m) / (0.015 * md);
        }
    }
    out
}

/// 威廉指标 `Williams %R`（值域 `[-100, 0]`）。
pub(crate) fn williams_r(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    for i in (period - 1)..n {
        let hi = series.high[(i + 1 - period)..=i]
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let lo = series.low[(i + 1 - period)..=i]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        let span = hi - lo;
        if span > 1e-12 && series.close[i].is_finite() {
            out[i] = ((hi - series.close[i]) / span * -100.0).clamp(-100.0, 0.0);
        }
    }
    out
}

/// 能量潮 `OBV`（严格因果累加）。
pub(crate) fn obv(series: &CandleSeries) -> Vec<f64> {
    let n = series.close.len();
    let mut out = vec![f64::NAN; n];
    if n == 0 {
        return out;
    }
    out[0] = 0.0;
    for i in 1..n {
        let prev = out[i - 1];
        let v = if series.volume[i].is_finite() { series.volume[i] } else { 0.0 };
        if series.close[i] > series.close[i - 1] {
            out[i] = prev + v;
        } else if series.close[i] < series.close[i - 1] {
            out[i] = prev - v;
        } else {
            out[i] = prev;
        }
    }
    out
}

/// 严格排除当前索引 `i` 的前 `period` 根最大/最小值 `(prev_max, prev_min)`。
pub(crate) fn rolling_prev_minmax(values: &[f64], period: usize) -> (Vec<f64>, Vec<f64>) {
    let n = values.len();
    let mut hi = vec![f64::NAN; n];
    let mut lo = vec![f64::NAN; n];
    if period == 0 || n <= period {
        return (hi, lo);
    }
    for i in period..n {
        let win = &values[(i - period)..i];
        if win.iter().any(|v| !v.is_finite()) {
            continue;
        }
        hi[i] = win.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        lo[i] = win.iter().copied().fold(f64::INFINITY, f64::min);
    }
    (hi, lo)
}

/// 吊灯退出通道（返回 `(active_stop, trend)`，`+1` 多头、`-1` 空头）。
pub(crate) fn chandelier_exit(
    series: &CandleSeries,
    period: usize,
    mult: f64,
) -> (Vec<f64>, Vec<i8>) {
    let n = series.close.len();
    let atr_vals = atr(series, period);
    let mut stop = vec![f64::NAN; n];
    let mut trend = vec![0i8; n];
    if period == 0 || n < period {
        return (stop, trend);
    }
    let mut long_stop = f64::NAN;
    let mut short_stop = f64::NAN;
    let mut dir = 1i8;
    for i in (period - 1)..n {
        let a = atr_vals[i];
        if !a.is_finite() || !series.close[i].is_finite() {
            continue;
        }
        let hh = series.high[(i + 1 - period)..=i]
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let ll = series.low[(i + 1 - period)..=i]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        let ls = hh - mult * a;
        let ss = ll + mult * a;
        if long_stop.is_nan() {
            long_stop = ls;
            short_stop = ss;
        } else {
            let pc = series.close[i - 1];
            long_stop = if pc > long_stop { ls.max(long_stop) } else { ls };
            short_stop = if pc < short_stop { ss.min(short_stop) } else { ss };
            if series.close[i] > short_stop {
                dir = 1;
            } else if series.close[i] < long_stop {
                dir = -1;
            }
        }
        trend[i] = dir;
        stop[i] = if dir > 0 { long_stop } else { short_stop };
    }
    (stop, trend)
}

/// 抛物线转向指标 `Parabolic SAR`（返回 `(sar, trend)`）。
pub(crate) fn parabolic_sar(
    series: &CandleSeries,
    af_start: f64,
    af_step: f64,
    af_max: f64,
) -> (Vec<f64>, Vec<i8>) {
    let n = series.close.len();
    let mut sar = vec![f64::NAN; n];
    let mut trend = vec![0i8; n];
    if n < 3 {
        return (sar, trend);
    }
    let mut is_long = series.close[1] >= series.close[0];
    let mut ep = if is_long { series.high[1] } else { series.low[1] };
    let mut cur_sar = if is_long { series.low[0] } else { series.high[0] };
    let mut af = af_start;
    sar[1] = cur_sar;
    trend[1] = if is_long { 1 } else { -1 };
    for i in 2..n {
        let mut next = cur_sar + af * (ep - cur_sar);
        if is_long {
            next = next.min(series.low[i - 1]).min(series.low[i - 2]);
            if series.low[i] < next {
                is_long = false;
                cur_sar = ep;
                ep = series.low[i];
                af = af_start;
            } else {
                cur_sar = next;
                if series.high[i] > ep {
                    ep = series.high[i];
                    af = (af + af_step).min(af_max);
                }
            }
        } else {
            next = next.max(series.high[i - 1]).max(series.high[i - 2]);
            if series.high[i] > next {
                is_long = true;
                cur_sar = ep;
                ep = series.high[i];
                af = af_start;
            } else {
                cur_sar = next;
                if series.low[i] < ep {
                    ep = series.low[i];
                    af = (af + af_step).min(af_max);
                }
            }
        }
        sar[i] = cur_sar;
        trend[i] = if is_long { 1 } else { -1 };
    }
    (sar, trend)
}

/// 考夫曼自适应移动均线 `KAMA`（返回 `(kama_line, efficiency_ratio)`）。
pub(crate) fn kama(
    close: &[f64],
    er_period: usize,
    fast_period: usize,
    slow_period: usize,
) -> (Vec<f64>, Vec<f64>) {
    let n = close.len();
    let mut out = vec![f64::NAN; n];
    let mut er_out = vec![f64::NAN; n];
    if er_period == 0 || n <= er_period {
        return (out, er_out);
    }
    let fast_sc = 2.0 / (fast_period as f64 + 1.0);
    let slow_sc = 2.0 / (slow_period as f64 + 1.0);
    let mut prev = close[er_period - 1];
    for i in er_period..n {
        let change = (close[i] - close[i - er_period]).abs();
        let mut vol = 0.0;
        for j in (i + 1 - er_period)..=i {
            vol += (close[j] - close[j - 1]).abs();
        }
        let er = if vol <= 1e-12 { 0.0 } else { (change / vol).clamp(0.0, 1.0) };
        let sc = (er * (fast_sc - slow_sc) + slow_sc).powi(2);
        prev = prev + sc * (close[i] - prev);
        out[i] = prev;
        er_out[i] = er;
    }
    (out, er_out)
}

/// `HalfTrend` 波段趋势指标（返回 `(ht_line, trend)`，使用 `ATR(20)` 保证及时预热）。
pub(crate) fn halftrend(
    series: &CandleSeries,
    amplitude: usize,
    channel_dev: f64,
) -> (Vec<f64>, Vec<i8>) {
    let n = series.close.len();
    let mut line = vec![f64::NAN; n];
    let mut trend = vec![0i8; n];
    let amp = amplitude.max(2);
    if n <= amp + 2 {
        return (line, trend);
    }
    let atr20 = atr(series, 20);
    let mut dir = 1i8;
    let mut max_low = series.low[amp];
    let mut min_high = series.high[amp];
    let mut up_val = series.low[amp];
    let mut down_val = series.high[amp];
    for i in amp..n {
        let high_ma = series.high[(i + 1 - amp)..=i].iter().sum::<f64>() / amp as f64;
        let low_ma = series.low[(i + 1 - amp)..=i].iter().sum::<f64>() / amp as f64;
        let hh = series.high[(i + 1 - amp)..=i].iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let ll = series.low[(i + 1 - amp)..=i].iter().copied().fold(f64::INFINITY, f64::min);
        let dev = if atr20[i].is_finite() { 0.5 * channel_dev * atr20[i] } else { 0.0 };
        if dir > 0 {
            max_low = max_low.max(ll);
            if high_ma < max_low && series.close[i] < series.low[i - 1] {
                dir = -1;
                min_high = hh;
                down_val = hh + dev;
            } else {
                up_val = (max_low - dev).max(up_val);
            }
        } else {
            min_high = min_high.min(hh);
            if low_ma > min_high && series.close[i] > series.high[i - 1] {
                dir = 1;
                max_low = ll;
                up_val = ll - dev;
            } else {
                down_val = (min_high + dev).min(down_val);
            }
        }
        trend[i] = dir;
        line[i] = if dir > 0 { up_val } else { down_val };
    }
    (line, trend)
}

/// 资金流量指标 `MFI`（成交量加权 RSI，值域 `[0, 100]`）。
pub(crate) fn mfi(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n <= period {
        return out;
    }
    let mut tp = vec![0.0; n];
    for i in 0..n {
        tp[i] = (series.high[i] + series.low[i] + series.close[i]) / 3.0;
    }
    for (i, slot) in out.iter_mut().enumerate().take(n).skip(period) {
        let mut pos_mf = 0.0;
        let mut neg_mf = 0.0;
        for j in (i + 1 - period)..=i {
            let mf = tp[j] * series.volume[j].max(0.0);
            if tp[j] > tp[j - 1] {
                pos_mf += mf;
            } else if tp[j] < tp[j - 1] {
                neg_mf += mf;
            }
        }
        if neg_mf <= 1e-12 {
            *slot = if pos_mf <= 1e-12 { 50.0 } else { 100.0 };
        } else {
            let mr = pos_mf / neg_mf;
            *slot = 100.0 - (100.0 / (1.0 + mr));
        }
    }
    out
}

/// 蔡金资金流 `CMF`（值域 `[-1, 1]`）。
pub(crate) fn cmf(series: &CandleSeries, period: usize) -> Vec<f64> {
    let n = series.close.len();
    let mut out = vec![f64::NAN; n];
    if period == 0 || n < period {
        return out;
    }
    for (i, slot) in out.iter_mut().enumerate().take(n).skip(period - 1) {
        let mut mfv_sum = 0.0;
        let mut vol_sum = 0.0;
        for j in (i + 1 - period)..=i {
            let hl = series.high[j] - series.low[j];
            let v = series.volume[j].max(0.0);
            let mfm = if hl <= 1e-12 {
                0.0
            } else {
                ((series.close[j] - series.low[j]) - (series.high[j] - series.close[j])) / hl
            };
            mfv_sum += mfm * v;
            vol_sum += v;
        }
        if vol_sum > 1e-12 {
            *slot = (mfv_sum / vol_sum).clamp(-1.0, 1.0);
        }
    }
    out
}

/// 滚动 `Z-Score = (x - mean) / std`（总体标准差）。
pub(crate) fn rolling_zscore(values: &[f64], window: usize) -> Vec<f64> {
    let n = values.len();
    let mut out = vec![f64::NAN; n];
    if window < 2 || n < window {
        return out;
    }
    for i in (window - 1)..n {
        let win = &values[(i + 1 - window)..=i];
        if win.iter().any(|v| !v.is_finite()) {
            continue;
        }
        let mean = win.iter().sum::<f64>() / window as f64;
        let var = win.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>() / window as f64;
        let sd = var.max(0.0).sqrt();
        if sd > 1e-12 {
            out[i] = (values[i] - mean) / sd;
        }
    }
    out
}

/// 阿隆指标 `Aroon`（返回 `(aroon_up, aroon_down)`，值域 `[0, 100]`）。
pub(crate) fn aroon(series: &CandleSeries, period: usize) -> (Vec<f64>, Vec<f64>) {
    let n = series.close.len();
    let mut up = vec![f64::NAN; n];
    let mut down = vec![f64::NAN; n];
    if period == 0 || n <= period {
        return (up, down);
    }
    for i in period..n {
        let mut hi_idx = i - period;
        let mut lo_idx = i - period;
        for j in (i - period)..=i {
            if series.high[j] >= series.high[hi_idx] {
                hi_idx = j;
            }
            if series.low[j] <= series.low[lo_idx] {
                lo_idx = j;
            }
        }
        up[i] = ((period - (i - hi_idx)) as f64 / period as f64) * 100.0;
        down[i] = ((period - (i - lo_idx)) as f64 / period as f64) * 100.0;
    }
    (up, down)
}

/// 涡旋指标 `Vortex`（返回 `(vi_plus, vi_minus)`）。
pub(crate) fn vortex(series: &CandleSeries, period: usize) -> (Vec<f64>, Vec<f64>) {
    let n = series.close.len();
    let mut vi_p = vec![f64::NAN; n];
    let mut vi_m = vec![f64::NAN; n];
    if period == 0 || n <= period {
        return (vi_p, vi_m);
    }
    for i in period..n {
        let mut vm_p = 0.0;
        let mut vm_m = 0.0;
        let mut tr_sum = 0.0;
        for j in (i + 1 - period)..=i {
            vm_p += (series.high[j] - series.low[j - 1]).abs();
            vm_m += (series.low[j] - series.high[j - 1]).abs();
            let pc = series.close[j - 1];
            tr_sum += (series.high[j] - series.low[j])
                .max((series.high[j] - pc).abs())
                .max((series.low[j] - pc).abs());
        }
        if tr_sum > 1e-12 {
            vi_p[i] = vm_p / tr_sum;
            vi_m[i] = vm_m / tr_sum;
        }
    }
    (vi_p, vi_m)
}

/// 严格因果资金费率对齐：每根 K 线取 `timestamp_ms <= bar.close_ts_ms` 的最近一次费率采样。
pub(crate) fn causal_funding_per_bar(
    bars: &[OhlcvCandle],
    funding: &[HourlyFundingSample],
) -> Vec<f64> {
    let mut per_bar = vec![f64::NAN; bars.len()];
    if funding.is_empty() {
        return per_bar;
    }
    let mut f_idx = 0usize;
    for (i, bar) in bars.iter().enumerate() {
        while f_idx + 1 < funding.len() && funding[f_idx + 1].timestamp_ms <= bar.close_ts_ms {
            f_idx += 1;
        }
        if f_idx < funding.len() && funding[f_idx].timestamp_ms <= bar.close_ts_ms {
            per_bar[i] = funding[f_idx].hourly_rate.to_f64().unwrap_or(0.0);
        }
    }
    per_bar
}

/// 严格因果多周期索引对齐：为每根小周期 K 线匹配最新**已完全闭合**的高周期 K 线索引（`htf.close_ts_ms <= ltf.close_ts_ms`）。
pub(crate) fn causal_htf_closed_indices(
    ltf_bars: &[OhlcvCandle],
    htf_bars: &[OhlcvCandle],
) -> Vec<Option<usize>> {
    let mut out = vec![None; ltf_bars.len()];
    if htf_bars.is_empty() {
        return out;
    }
    let mut h_idx = 0usize;
    for (i, lbar) in ltf_bars.iter().enumerate() {
        while h_idx + 1 < htf_bars.len() && htf_bars[h_idx + 1].close_ts_ms <= lbar.close_ts_ms {
            h_idx += 1;
        }
        if htf_bars[h_idx].close_ts_ms <= lbar.close_ts_ms {
            out[i] = Some(h_idx);
        }
    }
    out
}
