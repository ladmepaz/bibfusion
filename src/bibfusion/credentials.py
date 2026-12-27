"""Optional storage of the OpenAlex key in the Windows Credential Manager, encrypted by Windows."""

import ctypes
import sys

AVAILABLE = sys.platform == "win32"
TARGET = "BibFusion/OpenAlex"

if AVAILABLE:
    from ctypes import wintypes

    _GENERIC = 1
    _LOCAL_MACHINE = 2  # kept between sessions of this user, not synced to other computers
    _NOT_FOUND = 1168

    class _Credential(ctypes.Structure):
        _fields_ = [
            ("Flags", wintypes.DWORD),
            ("Type", wintypes.DWORD),
            ("TargetName", wintypes.LPWSTR),
            ("Comment", wintypes.LPWSTR),
            ("LastWritten", wintypes.FILETIME),
            ("CredentialBlobSize", wintypes.DWORD),
            ("CredentialBlob", ctypes.POINTER(ctypes.c_char)),
            ("Persist", wintypes.DWORD),
            ("AttributeCount", wintypes.DWORD),
            ("Attributes", ctypes.c_void_p),
            ("TargetAlias", wintypes.LPWSTR),
            ("UserName", wintypes.LPWSTR),
        ]

    _api = ctypes.WinDLL("advapi32", use_last_error=True)
    _api.CredWriteW.argtypes = [ctypes.POINTER(_Credential), wintypes.DWORD]
    _api.CredReadW.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(ctypes.POINTER(_Credential)),
    ]
    _api.CredDeleteW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD]
    _api.CredFree.argtypes = [ctypes.c_void_p]


def _check(done):
    """Raise OSError if a call failed. Return False if it failed only because there is no saved key."""
    if done:
        return True
    code = ctypes.get_last_error()
    if code == _NOT_FOUND:
        return False
    raise ctypes.WinError(code)


def load():
    """Saved key, or an empty string."""
    if not AVAILABLE:
        return ""
    found = ctypes.POINTER(_Credential)()
    if not _check(_api.CredReadW(TARGET, _GENERIC, 0, ctypes.byref(found))):
        return ""
    try:
        credential = found.contents
        return ctypes.string_at(credential.CredentialBlob, credential.CredentialBlobSize).decode("utf-8")
    finally:
        _api.CredFree(found)


def save(key):
    data = key.encode("utf-8")
    credential = _Credential(
        Type=_GENERIC, TargetName=TARGET, UserName="OpenAlex", Persist=_LOCAL_MACHINE,
        CredentialBlobSize=len(data),
        CredentialBlob=ctypes.cast(ctypes.create_string_buffer(data), ctypes.POINTER(ctypes.c_char)),
    )
    _check(_api.CredWriteW(ctypes.byref(credential), 0))


def delete():
    if AVAILABLE:
        _check(_api.CredDeleteW(TARGET, _GENERIC, 0))
