use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

macro_rules! define_id {
    ($name:ident) => {
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(pub Uuid);

        impl $name {
            pub const fn as_uuid(&self) -> Uuid {
                self.0
            }

            pub fn new_v4() -> Self {
                Self(Uuid::new_v4())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl From<Uuid> for $name {
            fn from(value: Uuid) -> Self {
                Self(value)
            }
        }

        impl From<$name> for Uuid {
            fn from(value: $name) -> Self {
                value.0
            }
        }
    };
}

define_id!(TenantId);
define_id!(JobId);
define_id!(AttemptId);
define_id!(AccountId);
define_id!(LeaseId);
define_id!(AuthSessionId);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_id_is_a_transparent_uuid_with_v4_generation() -> Result<(), serde_json::Error> {
        let uuid = Uuid::from_u128(1);
        macro_rules! check_id {
            ($name:ident) => {{
                let id = $name::from(uuid);
                assert_eq!(Uuid::from(id), uuid);
                assert_eq!(id.as_uuid(), uuid);
                assert_eq!(id.to_string(), uuid.to_string());
                assert_eq!(serde_json::to_value(id)?, serde_json::to_value(uuid)?);
                assert_eq!(
                    serde_json::from_value::<$name>(serde_json::to_value(uuid)?)?,
                    id
                );
                assert_eq!($name::new_v4().as_uuid().get_version_num(), 4);
            }};
        }

        check_id!(TenantId);
        check_id!(JobId);
        check_id!(AttemptId);
        check_id!(AccountId);
        check_id!(LeaseId);
        check_id!(AuthSessionId);
        Ok(())
    }
}
