package com.aiinterview.notification.email;

/** 받는 사람 연락처 (설계 문서 3-2의 4-1). 메일을 보내는 동안만 쓰고 저장하지 않는다. */
record UserContact(String email, String name) {

    /** 로그에 찍혀도 개인정보가 남지 않도록 가린다. */
    @Override
    public String toString() {
        return "UserContact[***]";
    }
}
