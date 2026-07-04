import requests
import re
import os
import time

BASE_URL = "http://localhost:8000/api/v1"
LOG_PATH = "/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/otp_delivery.log"

def get_latest_otp(email, keyword="Reset password OTP"):
    # Read the log file and find the latest OTP matching email & keyword
    if not os.path.exists(LOG_PATH):
        return None
    with open(LOG_PATH, "r") as f:
        lines = f.readlines()
    
    # Traverse in reverse to find the latest
    for line in reversed(lines):
        if email in line and keyword in line:
            m = re.search(r"is\s+(\d{6})", line)
            if m:
                return m.group(1)
    return None

def test_otp_auth():
    print("=== Testing Forgot Password OTP Flow ===")
    email = "test_creator@example.com"
    
    # 1. Request OTP
    print("1. Requesting Forgot Password OTP...")
    r = requests.post(f"{BASE_URL}/auth/forgot-password/request", json={"email": email})
    print("Status:", r.status_code, r.text)
    assert r.status_code == 200, "Forgot password request failed"
    
    # Wait for file write
    time.sleep(1)
    
    # 2. Retrieve OTP
    otp = get_latest_otp(email, "Reset password OTP")
    print("Retrieved OTP:", otp)
    assert otp is not None, "Failed to retrieve Forgot Password OTP from log"
    
    # 3. Reset Password
    print("2. Resetting password with OTP...")
    payload_reset = {
        "email": email,
        "otp": otp,
        "new_password": "newsecurepassword123"
    }
    r = requests.post(f"{BASE_URL}/auth/forgot-password/reset", json=payload_reset)
    print("Status:", r.status_code, r.text)
    assert r.status_code == 200, "Forgot password reset failed"
    
    # 4. Try Login with new password
    print("3. Logging in with new password...")
    r = requests.post(f"{BASE_URL}/auth/login", json={"email": email, "password": "newsecurepassword123"})
    print("Status:", r.status_code)
    assert r.status_code == 200, "Login with reset password failed"
    token = r.json().get("token")
    print("Login successful! Got token:", token[:15] + "...")

    print("\n=== Testing OTP Login Flow (Auto-registration) ===")
    otp_email = "new_otp_user@example.com"
    
    # 1. Request Login OTP
    print("1. Requesting Login OTP...")
    r = requests.post(f"{BASE_URL}/auth/login-otp/request", json={"email": otp_email})
    print("Status:", r.status_code, r.text)
    assert r.status_code == 200, "Login OTP request failed"
    
    time.sleep(1)
    
    # 2. Retrieve OTP
    otp_login = get_latest_otp(otp_email, "Login OTP")
    print("Retrieved OTP:", otp_login)
    assert otp_login is not None, "Failed to retrieve Login OTP from log"
    
    # 3. Verify Login OTP
    print("2. Verifying Login OTP...")
    r = requests.post(f"{BASE_URL}/auth/login-otp/verify", json={"email": otp_email, "otp": otp_login})
    print("Status:", r.status_code)
    assert r.status_code == 200, "Login OTP verification failed"
    data = r.json()
    print("OTP Login successful! Got token:", data.get("token")[:15] + "...")
    print("Auto-registered User:", data.get("name"))
    
    print("\n=== ALL AUTHENTICATION FLOW TESTS PASSED! ===")

if __name__ == "__main__":
    test_otp_auth()
