CREATE TABLE IF NOT EXISTS table_m3 (
    "ID" INT PRIMARY KEY,
    "Age" INT,
    "Experience" INT,
    "Income" INT,
    "ZIP Code" INT,
    "Family" INT,
    "CCAvg" VARCHAR(20),
    "Education" INT,
    "Mortgage" INT,
    "Personal Loan" INT,
    "Securities Account" INT,
    "CD Account" INT,
    "Online" INT,
    "CreditCard" INT
);

COPY table_m3(
    "ID", "Age", "Experience", "Income", "ZIP Code", "Family",
    "CCAvg", "Education", "Mortgage", "Personal Loan",
    "Securities Account", "CD Account", "Online", "CreditCard"
)
FROM '/tmp/data_raw.csv'
DELIMITER ','
CSV HEADER;