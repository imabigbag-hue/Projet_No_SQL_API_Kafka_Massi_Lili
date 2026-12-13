CREATE TABLE IF NOT EXISTS mesures (
    sensor_id INTEGER NOT NULL,
    station TEXT NOT NULL,
    horodatage TIMESTAMPTZ NOT NULL,
    polluant VARCHAR(20) NOT NULL,
    valeur DOUBLE PRECISION NOT NULL,
    unite VARCHAR(20) NOT NULL,

    CHECK (valeur >= 0),
    PRIMARY KEY (sensor_id, horodatage)
);

CREATE TABLE IF NOT EXISTS rejets (
    id SERIAL PRIMARY KEY,
    sensor_id INTEGER NOT NULL,
    contenu JSONB NOT NULL,
    raison TEXT NOT NULL,
    recu_le TIMESTAMPTZ DEFAULT NOW(),
    empreinte TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS suivi_batch (
    sensor_id INTEGER PRIMARY KEY,
    dernier_horodatage TIMESTAMPTZ NOT NULL
);

-- Les fichiers immuables deja importes ne sont plus retraites.
CREATE TABLE IF NOT EXISTS fichiers_batch (
    sensor_id INTEGER NOT NULL,
    empreinte TEXT NOT NULL,
    nom_fichier TEXT NOT NULL,
    traite_le TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sensor_id, empreinte)
);
