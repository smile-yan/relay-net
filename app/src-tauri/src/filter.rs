//! 代理规则：允许/禁止的网段（CIDR）与域名。
//!
//! 判定顺序：先禁止、后允许。允许列表为空表示“允许所有”（在该类别内）。

use std::net::{IpAddr, SocketAddr};

use ipnet::IpNet;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FilterConfig {
    /// 允许的网段，每行一条 CIDR，如 10.0.0.0/8
    pub allow_networks: Vec<String>,
    /// 禁止的网段
    pub deny_networks: Vec<String>,
    /// 允许的域名，如 example.com（含子域名）或 *.corp.local
    pub allow_domains: Vec<String>,
    /// 禁止的域名
    pub deny_domains: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Filter {
    allow_nets: Vec<IpNet>,
    deny_nets: Vec<IpNet>,
    allow_domains: Vec<String>,
    deny_domains: Vec<String>,
}

impl Filter {
    pub fn from_config(cfg: &FilterConfig) -> Result<Self, String> {
        let parse_nets = |list: &[String]| -> Result<Vec<IpNet>, String> {
            list.iter()
                .map(|s| {
                    s.trim()
                        .parse::<IpNet>()
                        .map_err(|e| format!("无效网段 {s:?}: {e}"))
                })
                .collect()
        };
        let clean = |list: &[String]| -> Vec<String> {
            list.iter()
                .map(|s| s.trim().trim_end_matches('.').to_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        };
        Ok(Self {
            allow_nets: parse_nets(&cfg.allow_networks)?,
            deny_nets: parse_nets(&cfg.deny_networks)?,
            allow_domains: clean(&cfg.allow_domains),
            deny_domains: clean(&cfg.deny_domains),
        })
    }

    /// 解析目标主机名前的规则校验（域名规则 + IP 字面量规则）。
    pub fn check_host(&self, host: &str) -> Result<(), String> {
        let host = host.trim().trim_end_matches('.').to_lowercase();
        if host.is_empty() {
            return Err("目标主机为空".to_string());
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            return self.check_ip(ip);
        }
        if self.matches(&self.deny_domains, &host) {
            return Err(format!("域名 {host} 已被禁止"));
        }
        if !self.allow_domains.is_empty() && !self.matches(&self.allow_domains, &host) {
            return Err(format!("域名 {host} 不在允许列表中"));
        }
        Ok(())
    }

    /// 解析目标并做网段级校验，返回可连接的地址。
    pub async fn resolve(&self, host: &str, port: u16) -> Result<SocketAddr, String> {
        let host_norm = host.trim().trim_end_matches('.').to_lowercase();
        if let Ok(ip) = host_norm.parse::<IpAddr>() {
            self.check_ip(ip)?;
            return Ok(SocketAddr::new(ip, port));
        }
        let mut allowed = self.allow_nets.is_empty();
        let mut first: Option<SocketAddr> = None;
        let mut iter = tokio::net::lookup_host((host_norm.as_str(), port))
            .await
            .map_err(|e| format!("DNS 解析 {host} 失败: {e}"))?;
        while let Some(sa) = iter.next() {
            let ip = sa.ip();
            if self.deny_nets.iter().any(|n| n.contains(&ip)) {
                return Err(format!("域名解析到被禁止的网段 IP {ip}"));
            }
            if self.allow_nets.iter().any(|n| n.contains(&ip)) {
                allowed = true;
            }
            if first.is_none() {
                first = Some(sa);
            }
        }
        let addr = first.ok_or_else(|| format!("域名 {host} 无解析结果"))?;
        if !allowed {
            return Err(format!("域名 {host} 的解析结果不在允许的网段内"));
        }
        Ok(addr)
    }

    fn check_ip(&self, ip: IpAddr) -> Result<(), String> {
        if self.deny_nets.iter().any(|n| n.contains(&ip)) {
            return Err(format!("IP {ip} 在禁止网段内"));
        }
        if !self.allow_nets.is_empty() && !self.allow_nets.iter().any(|n| n.contains(&ip)) {
            return Err(format!("IP {ip} 不在允许网段内"));
        }
        Ok(())
    }

    fn matches(&self, patterns: &[String], host: &str) -> bool {
        patterns.iter().any(|p| {
            let base = p.strip_prefix("*.").unwrap_or(p);
            !base.is_empty() && (host == base || host.ends_with(&format!(".{base}")))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Filter {
        Filter {
            allow_nets: vec!["10.0.0.0/8".parse().unwrap()],
            deny_nets: vec!["10.9.9.0/24".parse().unwrap()],
            allow_domains: vec!["example.com".into(), "*.corp.local".into()],
            deny_domains: vec!["bad.example.com".into()],
        }
    }

    #[test]
    fn domain_rules() {
        let f = sample();
        assert!(f.check_host("www.example.com").is_ok());
        assert!(f.check_host("example.com.").is_ok());
        assert!(f.check_host("bad.example.com").is_err());
        assert!(f.check_host("other.com").is_err());
        assert!(f.check_host("x.corp.local").is_ok());
        assert!(f.check_host("corp.local").is_ok());
    }

    #[test]
    fn ip_rules() {
        let f = sample();
        assert!(f.check_host("10.1.2.3").is_ok());
        assert!(f.check_host("10.9.9.1").is_err());
        assert!(f.check_host("192.168.1.1").is_err());
    }

    #[test]
    fn empty_filter_allows_all() {
        let f = Filter::default();
        assert!(f.check_host("anything.example.org").is_ok());
        assert!(f.check_host("8.8.8.8").is_ok());
    }

    #[test]
    fn bad_cidr_is_error() {
        let cfg = FilterConfig {
            allow_networks: vec!["not-a-cidr".into()],
            ..Default::default()
        };
        assert!(Filter::from_config(&cfg).is_err());
    }
}
