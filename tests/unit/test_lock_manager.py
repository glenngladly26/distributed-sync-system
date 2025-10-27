import pytest
from src.nodes.lock_manager import LockManager, LockState

# 'fixture' adalah fungsi spesial pytest yang berjalan sebelum tes
# Ini menyediakan 'setup' yang bersih untuk setiap tes
@pytest.fixture
def manager():
    """Menyediakan instance LockManager yang bersih untuk setiap tes."""
    return LockManager(node_id="test_node")


def test_acquire_exclusive_on_free_lock(manager):
    """
    Tes Skenario: Klien A meminta lock EKSKLUSIF pada sumber daya yang bebas.
    Hasil: Harus berhasil.
    """
    # Arrange (Pengaturan)
    command = {
        "op": "acquire", 
        "lock_name": "res1", 
        "client_id": "clientA", 
        "mode": "exclusive"
    }

    # Act (Tindakan)
    result = manager.apply(command)

    # Assert (Verifikasi)
    assert result['status'] == 'granted'
    assert manager.locks['res1']['state'] == LockState.EXCLUSIVE
    assert 'clientA' in manager.locks['res1']['owners']

def test_acquire_shared_on_free_lock(manager):
    """
    Tes Skenario: Klien A meminta lock SHARED.
    Hasil: Harus berhasil.
    """
    # Arrange
    command = {
        "op": "acquire", 
        "lock_name": "res1", 
        "client_id": "clientA", 
        "mode": "shared"
    }
    
    # Act
    result = manager.apply(command)

    # Assert
    assert result['status'] == 'granted'
    assert manager.locks['res1']['state'] == LockState.SHARED
    assert 'clientA' in manager.locks['res1']['owners']

def test_multiple_shared_locks_succeed(manager):
    """
    Tes Skenario: Klien A mendapatkan lock SHARED, lalu Klien B meminta lock SHARED.
    Hasil: Keduanya harus berhasil.
    """
    # Arrange
    cmd_A = {"op": "acquire", "lock_name": "res1", "client_id": "clientA", "mode": "shared"}
    cmd_B = {"op": "acquire", "lock_name": "res1", "client_id": "clientB", "mode": "shared"}
    manager.apply(cmd_A) # Klien A berhasil

    # Act
    result_B = manager.apply(cmd_B) # Klien B mencoba

    # Assert
    assert result_B['status'] == 'granted'
    assert manager.locks['res1']['state'] == LockState.SHARED
    # Verifikasi keduanya adalah pemilik
    assert 'clientA' in manager.locks['res1']['owners']
    assert 'clientB' in manager.locks['res1']['owners']

def test_exclusive_lock_blocks_shared_lock(manager):
    """
    Tes Skenario: Klien A punya lock EKSKLUSIF. Klien B mencoba mendapatkan lock SHARED.
    Hasil: Klien B harus MENUNGGU.
    """
    # Arrange
    cmd_A = {"op": "acquire", "lock_name": "res1", "client_id": "clientA", "mode": "exclusive"}
    cmd_B = {"op": "acquire", "lock_name": "res1", "client_id": "clientB", "mode": "shared"}
    manager.apply(cmd_A) # Klien A berhasil

    # Act
    result_B = manager.apply(cmd_B) # Klien B mencoba

    # Assert
    assert result_B['status'] == 'waiting'
    # Pastikan Klien A masih satu-satunya pemilik
    assert manager.locks['res1']['owners'] == {'clientA'}
    # Pastikan Klien B ada di antrian
    assert manager.wait_queue['res1'][0] == ('clientB', 'shared')
    
def test_shared_lock_blocks_exclusive_lock(manager):
    """
    Tes Skenario: Klien A punya lock SHARED. Klien B mencoba mendapatkan lock EKSKLUSIF.
    Hasil: Klien B harus MENUNGGU.
    """
    # Arrange
    cmd_A = {"op": "acquire", "lock_name": "res1", "client_id": "clientA", "mode": "shared"}
    cmd_B = {"op": "acquire", "lock_name": "res1", "client_id": "clientB", "mode": "exclusive"}
    manager.apply(cmd_A) # Klien A berhasil

    # Act
    result_B = manager.apply(cmd_B) # Klien B mencoba

    # Assert
    assert result_B['status'] == 'waiting'
    assert manager.locks['res1']['owners'] == {'clientA'}
    assert manager.wait_queue['res1'][0] == ('clientB', 'exclusive')

def test_release_lock_frees_resource(manager):
    """
    Tes Skenario: Klien A mengambil dan melepas lock.
    Hasil: Lock harus kembali ke status FREE.
    """
    # Arrange
    cmd_acq = {"op": "acquire", "lock_name": "res1", "client_id": "clientA", "mode": "exclusive"}
    cmd_rel = {"op": "release", "lock_name": "res1", "client_id": "clientA"}
    manager.apply(cmd_acq)
    assert manager.locks['res1']['state'] == LockState.EXCLUSIVE # Verifikasi setup

    # Act
    result_rel = manager.apply(cmd_rel)

    # Assert
    assert result_rel['status'] == 'released'
    assert manager.locks['res1']['state'] == LockState.FREE
    assert len(manager.locks['res1']['owners']) == 0

def test_release_lock_processes_wait_queue(manager):
    """
    Tes Skenario: A punya lock EKSKLUSIF. B menunggu. A melepas lock.
    Hasil: B harus secara otomatis mendapatkan lock.
    """
    # Arrange
    cmd_A_acq = {"op": "acquire", "lock_name": "res1", "client_id": "clientA", "mode": "exclusive"}
    cmd_B_acq = {"op": "acquire", "lock_name": "res1", "client_id": "clientB", "mode": "exclusive"}
    cmd_A_rel = {"op": "release", "lock_name": "res1", "client_id": "clientA"}
    
    manager.apply(cmd_A_acq) # A dapat lock
    manager.apply(cmd_B_acq) # B menunggu
    
    # Verifikasi setup
    assert manager.locks['res1']['owners'] == {'clientA'}
    assert len(manager.wait_queue['res1']) == 1

    # Act
    manager.apply(cmd_A_rel) # A melepas lock

    # Assert
    # Ajaib! B sekarang adalah pemiliknya
    assert manager.locks['res1']['state'] == LockState.EXCLUSIVE
    assert manager.locks['res1']['owners'] == {'clientB'}
    # Antrian sekarang kosong
    assert len(manager.wait_queue['res1']) == 0