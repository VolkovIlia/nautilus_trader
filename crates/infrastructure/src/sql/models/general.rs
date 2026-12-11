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

use nautilus_model::identifiers::{ClientId, ClientOrderId, PositionId};
use sqlx::{Error, FromRow, Row, postgres::PgRow};

#[derive(Debug, sqlx::FromRow)]
pub struct GeneralRow {
    pub id: String,
    pub value: Vec<u8>,
}

#[derive(Debug)]
pub struct OrderEventOrderClientIdCombination {
    pub client_order_id: ClientOrderId,
    pub client_id: ClientId,
}

impl<'r> FromRow<'r, PgRow> for OrderEventOrderClientIdCombination {
    fn from_row(row: &'r PgRow) -> Result<Self, Error> {
        let client_order_id = ClientOrderId::new_checked(
            row.try_get::<&str, _>("client_order_id")?,
        )
        .map_err(|error| Error::ColumnDecode {
            index: "client_order_id".to_owned(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                error.to_string(),
            )),
        })?;
        let client_id =
            ClientId::new_checked(row.try_get::<&str, _>("client_id")?).map_err(|error| {
                Error::ColumnDecode {
                    index: "client_id".to_owned(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        error.to_string(),
                    )),
                }
            })?;
        Ok(Self {
            client_order_id,
            client_id,
        })
    }
}

#[derive(Debug)]
pub struct OrderPositionIndexRow {
    pub client_order_id: ClientOrderId,
    pub position_id: PositionId,
}

impl<'r> FromRow<'r, PgRow> for OrderPositionIndexRow {
    fn from_row(row: &'r PgRow) -> Result<Self, Error> {
        let client_order_id = ClientOrderId::new_checked(
            row.try_get::<&str, _>("client_order_id")?,
        )
        .map_err(|error| Error::ColumnDecode {
            index: "client_order_id".to_owned(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                error.to_string(),
            )),
        })?;
        let position_id =
            PositionId::new_checked(row.try_get::<&str, _>("position_id")?).map_err(|error| {
                Error::ColumnDecode {
                    index: "position_id".to_owned(),
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        error.to_string(),
                    )),
                }
            })?;
        Ok(Self {
            client_order_id,
            position_id,
        })
    }
}
