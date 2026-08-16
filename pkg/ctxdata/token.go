package ctxdata

import "github.com/golang-jwt/jwt/v5"

const Identify = "uid"

func GetJwtToken(secretKey string, iat, seconds int64, uid string) (string, error) {
	claims := jwt.MapClaims{
		"exp":    iat + seconds,
		"iat":    iat,
		Identify: uid,
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(secretKey))
}
