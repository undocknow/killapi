use crate::time::rfc3339;
use parking_lot::RwLock;
use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PriceError {
    #[error("price history I/O: {0}")]
    Io(#[from] io::Error),
    #[error("price history JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("price history request: {0}")]
    Request(#[from] reqwest::Error),
    #[error("price history is invalid: {0}")]
    Invalid(String),
}

#[derive(Clone, Debug)]
pub struct PriceHistory {
    root: Arc<PathBuf>,
    days: Arc<RwLock<HashMap<String, Arc<BTreeMap<u64, f64>>>>>,
}

impl PriceHistory {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Arc::new(root.into()),
            days: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn day_path(&self, date: &str) -> PathBuf {
        self.root.join(format!("{date}.json"))
    }

    pub fn price_for_time(&self, type_id: u64, timestamp: u32) -> Option<f64> {
        let date = pricing_date(timestamp);
        self.price_for_date(type_id, &date).or_else(|| {
            let previous = latest_completed_date(timestamp);
            (previous != date)
                .then(|| self.price_for_date(type_id, &previous))
                .flatten()
        })
    }

    pub fn current_price(&self, type_id: u64, now: u32) -> Option<f64> {
        self.price_for_time(type_id, now)
    }

    pub fn price_for_date(&self, type_id: u64, date: &str) -> Option<f64> {
        if let Some(day) = self.days.read().get(date).cloned() {
            return day
                .get(&type_id)
                .copied()
                .filter(|price| price.is_finite() && *price >= 0.0);
        }
        let day = self.load_day(date).ok().flatten().map(Arc::new)?;
        self.days.write().insert(date.to_owned(), day.clone());
        day.get(&type_id)
            .copied()
            .filter(|price| price.is_finite() && *price >= 0.0)
    }

    pub fn price_or_default(&self, type_id: Option<u64>, timestamp: u32) -> f64 {
        type_id
            .and_then(|id| self.price_for_time(id, timestamp))
            .unwrap_or(0.01)
    }

    pub fn load_day(&self, date: &str) -> Result<Option<BTreeMap<u64, f64>>, PriceError> {
        let path = self.day_path(date);
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let prices = serde_json::from_slice(&bytes)?;
        Ok(Some(prices))
    }

    pub fn write_day(&self, date: &str, prices: &BTreeMap<u64, f64>) -> Result<(), PriceError> {
        fs::create_dir_all(&*self.root)?;
        let path = self.day_path(date);
        let temporary = path.with_extension("json.tmp");
        fs::write(&temporary, serde_json::to_vec(prices)?)?;
        fs::rename(temporary, path)?;
        self.days
            .write()
            .insert(date.to_owned(), Arc::new(prices.clone()));
        Ok(())
    }

    pub async fn download_market_prices(
        &self,
        client: &reqwest::Client,
        base_url: &str,
        timestamp: u32,
    ) -> Result<usize, PriceError> {
        #[derive(serde::Deserialize)]
        struct MarketPrice {
            type_id: u64,
            average_price: Option<f64>,
        }
        let url = format!("{}/markets/prices/", base_url.trim_end_matches('/'));
        let response = client.get(url).send().await?.error_for_status()?;
        let current = response.json::<Vec<MarketPrice>>().await?;
        if current.is_empty() {
            return Err(PriceError::Invalid("empty market price response".into()));
        }
        let date = pricing_date(timestamp);
        let mut prices = self.load_day(&date)?.unwrap_or_default();
        for item in current {
            if let Some(price) = item.average_price {
                if price.is_finite() && price > 0.0 {
                    prices.insert(item.type_id, price);
                }
            }
        }
        self.write_day(&date, &prices)?;
        Ok(prices.len())
    }

    pub async fn download_day(
        &self,
        client: &reqwest::Client,
        base_url: &str,
        date: &str,
    ) -> Result<usize, PriceError> {
        let url = format!("{}/api/prices/date/{date}/", base_url.trim_end_matches('/'));
        let response = client.get(url).send().await?.error_for_status()?;
        let prices = response.json::<BTreeMap<u64, f64>>().await?;
        if prices.is_empty() {
            return Err(PriceError::Invalid("empty daily snapshot".into()));
        }
        self.write_day(date, &prices)?;
        Ok(prices.len())
    }

    pub fn dates(&self) -> Result<Vec<String>, PriceError> {
        let mut dates = Vec::new();
        for entry in fs::read_dir(&*self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if let Some(date) = name.strip_suffix(".json") {
                if date.len() == 10
                    && date
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte == b'-')
                {
                    dates.push(date.to_owned());
                }
            }
        }
        dates.sort();
        Ok(dates)
    }
}

pub fn pricing_date(timestamp: u32) -> String {
    rfc3339(timestamp.saturating_sub(3_601))[..10].to_owned()
}

pub fn latest_completed_date(timestamp: u32) -> String {
    pricing_date(timestamp.saturating_sub(86_400))
}

pub fn is_valid_date(date: &str) -> bool {
    if date.len() != 10 {
        return false;
    }
    let bytes = date.as_bytes();
    bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit())
}

pub fn is_fitted_flag(flag: Option<u64>) -> bool {
    matches!(
        flag,
        Some(
            11..=18
            | 19..=26
            | 27..=34
            | 87
            | 88
            | 89
            | 90
            | 92..=99
            | 125..=132
            | 133
            | 155
            | 158
            | 159..=163
            | 164..=165,
        )
    )
}

pub fn value_item(
    history: &PriceHistory,
    timestamp: u32,
    item_type: Option<u64>,
    singleton: Option<u8>,
    quantity: u64,
) -> f64 {
    let unit = if singleton == Some(2) {
        0.01
    } else {
        history.price_or_default(item_type, timestamp)
    };
    unit * quantity as f64
}

pub fn date_range(from: &str, to: &str) -> Result<Vec<String>, PriceError> {
    if !is_valid_date(from) || !is_valid_date(to) || from > to {
        return Err(PriceError::Invalid(
            "expected YYYY-MM-DD dates in ascending order".into(),
        ));
    }
    let start = crate::time::parse_esi_time(&format!("{from}T00:00:00Z"))
        .ok_or_else(|| PriceError::Invalid("invalid start date".into()))?;
    let end = crate::time::parse_esi_time(&format!("{to}T00:00:00Z"))
        .ok_or_else(|| PriceError::Invalid("invalid end date".into()))?;
    Ok((start..=end)
        .step_by(86_400)
        .map(|timestamp| rfc3339(timestamp)[..10].to_owned())
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn date_and_item_valuation_follow_provider_rules() {
        let dir = tempdir().unwrap();
        let history = PriceHistory::new(dir.path());
        let mut prices = BTreeMap::new();
        prices.insert(587, 12.5);
        history.write_day("2020-01-01", &prices).unwrap();
        assert_eq!(pricing_date(1_577_921_045), "2020-01-01");
        assert_eq!(history.price_for_time(587, 1_577_921_045), Some(12.5));
        assert_eq!(
            value_item(&history, 1_577_921_045, Some(587), None, 2),
            25.0
        );
        assert_eq!(
            value_item(&history, 1_577_921_045, Some(587), Some(2), 2),
            0.02
        );
        assert_eq!(history.price_for_time(999, 1_577_921_045), None);
    }
}
