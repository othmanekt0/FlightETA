-- Données 100 % fictives
CREATE TABLE agents (
  agent_id INT AUTO_INCREMENT PRIMARY KEY,
  nom VARCHAR(50), email VARCHAR(50), telephone VARCHAR(20), role VARCHAR(20)
);
CREATE TABLE affectations (
  affectation_id INT AUTO_INCREMENT PRIMARY KEY,
  vol VARCHAR(10), porte VARCHAR(5), agent_id INT, statut VARCHAR(20)
);
INSERT INTO agents (nom, email, telephone, role) VALUES
  ('Sara Exemple',  'sara@example.com',  '0600000001', 'BAGAGES'),
  ('Omar Exemple',  'omar@example.com',  '0600000002', 'PISTE'),
  ('Imane Exemple', 'imane@example.com', '0600000003', 'ACCUEIL');
INSERT INTO affectations (vol, porte, agent_id, statut) VALUES
  ('AFR23M', 'E22', 1, 'PREVUE'), ('UAE25K', 'E24', 2, 'PREVUE'), ('EZY87YL', 'A05', 3, 'PREVUE');

-- Droits pour lire le journal de MySQL (binlog)
GRANT RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
