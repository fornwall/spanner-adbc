use adbc_core::options::OptionValue;

use crate::OPTION_RPC_TIMEOUT_QUERY as QUERY;
use crate::options::SharedConfig;

#[test]
fn zero_disables_but_still_round_trips() {
    let mut config = SharedConfig::default();
    for value in ["0".into(), OptionValue::Int(0), OptionValue::Double(0.0)] {
        config.set_option(QUERY, value).unwrap();
        assert_eq!(config.option_string(QUERY).unwrap(), "0");
        assert_eq!(config.timeouts.query_timeout(), None);
    }
}
