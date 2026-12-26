use geoengine_error::classified_error;
use std::str::FromStr;

use geoengine_datatypes::{
    primitives::{Coordinate2D, SpatialPartition2D},
    spatial_reference::{
        CrsMetadataLookup, MixedCrsMetadataProvider, SpatialReference, SpatialReferenceAuthority,
    },
};
use strum::IntoStaticStr;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct UtmZone {
    pub zone: u8,
    pub direction: UtmZoneDirection,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum UtmZoneDirection {
    North,
    South,
}

#[classified_error]
#[derive(IntoStaticStr)]
pub enum UtmZoneError {
    #[error(invalid_input)]
    IdMustStartWithUtm,
    #[error(invalid_input)]
    DirectionNotNorthOrSouth,
    #[error(invalid_input)]
    ZoneSuffixNotANumber,
}

impl UtmZone {
    pub fn epsg_code(self) -> u32 {
        match self.direction {
            UtmZoneDirection::North => 32600 + u32::from(self.zone),
            UtmZoneDirection::South => 32700 + u32::from(self.zone),
        }
    }

    pub fn spatial_reference(self) -> SpatialReference {
        SpatialReference::new(SpatialReferenceAuthority::Epsg, self.epsg_code())
    }

    pub fn extent(self) -> Option<SpatialPartition2D> {
        // TODO: as Sentinel uses enlarged grids, we could return a larger extent
        MixedCrsMetadataProvider::default()
            .lookup(self.spatial_reference())
            .and_then(|metadata| metadata.area_of_use())
            .ok()
    }

    pub fn native_extent(self) -> SpatialPartition2D {
        match (self.zone, self.direction) {
            (32 | 34 | 36, UtmZoneDirection::North) => SpatialPartition2D::new_unchecked(
                Coordinate2D::new(199_980.0, 8_000_040.0),
                Coordinate2D::new(909_780.0, -9_780.0),
            ),
            (60, UtmZoneDirection::North) => SpatialPartition2D::new_unchecked(
                Coordinate2D::new(199_980.0, 9_100_020.0),
                Coordinate2D::new(809_760.0, -9_780.0),
            ),
            (_, UtmZoneDirection::North) => SpatialPartition2D::new_unchecked(
                Coordinate2D::new(199_980.0, 9_400_020.0),
                Coordinate2D::new(909_780.0, -9_780.0),
            ),
            (1, UtmZoneDirection::South) => SpatialPartition2D::new_unchecked(
                Coordinate2D::new(99_960.0, 10_000_000.0),
                Coordinate2D::new(909_780.0, 690_220.0),
            ),
            (60, UtmZoneDirection::South) => SpatialPartition2D::new_unchecked(
                Coordinate2D::new(199_980.0, 10_000_000.0),
                Coordinate2D::new(809_760.0, 890_200.0),
            ),
            (_, UtmZoneDirection::South) => SpatialPartition2D::new_unchecked(
                Coordinate2D::new(199_980.0, 10_000_000.0),
                Coordinate2D::new(909_780.0, 690_220.0),
            ),
        }
    }
}

impl FromStr for UtmZone {
    type Err = UtmZoneError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.len() < 5 || &s[..3] != "UTM" {
            return Err(UtmZoneError::IdMustStartWithUtm);
        }

        let (zone_str, dir_char) = s[3..].split_at(s.len() - 4);
        let zone = zone_str
            .parse::<u8>()
            .map_err(|_| UtmZoneError::ZoneSuffixNotANumber)?;

        // TODO: check if zone is in valid range

        let north = match dir_char {
            "N" => UtmZoneDirection::North,
            "S" => UtmZoneDirection::South,
            _ => return Err(UtmZoneError::DirectionNotNorthOrSouth),
        };

        Ok(Self {
            zone,
            direction: north,
        })
    }
}

impl std::fmt::Display for UtmZone {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "UTM{}{}",
            self.zone,
            match self.direction {
                UtmZoneDirection::North => "N",
                UtmZoneDirection::South => "S",
            }
        )
    }
}

impl UtmZone {
    pub fn zones() -> impl Iterator<Item = Self> {
        (1..=60).flat_map(|zone| {
            vec![
                UtmZone {
                    zone,
                    direction: UtmZoneDirection::North,
                },
                UtmZone {
                    zone,
                    direction: UtmZoneDirection::South,
                },
            ]
        })
    }
}
